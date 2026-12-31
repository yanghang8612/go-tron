package blockbuffer

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

var benchmarkLayerBloomProbeSink bool

func TestLayerBloomHashByteStringParity(t *testing.T) {
	for _, key := range []string{"", "a", "state-commitment-branch-v1-0123456789abcdef"} {
		if got, want := layerBloomHashBytes([]byte(key)), layerBloomHashString(key); got != want {
			t.Fatalf("hash parity for %q: bytes=%x string=%x", key, got, want)
		}
	}
}

func TestLayerBloomProbeMatchesHash(t *testing.T) {
	const keysPerLayer = 64
	for _, tc := range []struct {
		hash uint64
		mask uint64
	}{
		{0, 3},
		{^uint64(0), 1<<63 | 1},
		{7<<32 | 7<<38 | 0x73, 1<<7 | 1<<8},
		{5<<32 | 54<<38 | 0x73, 1<<5 | 1<<54},
	} {
		probe := makeLayerBloomProbe(tc.hash)
		if !probe.isValid() || probe.hash != tc.hash || probe.bitMask != tc.mask {
			t.Fatalf("hash %x: probe %+v, want mask %x", tc.hash, probe, tc.mask)
		}
		for _, keys := range []int{keysPerLayer, keysPerLayer * layerBloomSegmentSize} {
			b := newLayerBloom(keys)
			word := tc.hash & b.wordMask
			// Use known bits to check both paths independently, including a
			// partial match where just one bit is already present.
			for _, bits := range []uint64{0, tc.mask & (tc.mask - 1), tc.mask} {
				b.words[word].Store(bits)
				if got, want := b.mayContainProbe(probe), b.mayContainHash(tc.hash); got != want || got != (bits == tc.mask) {
					t.Fatalf("hash %x keys %d bits %x: probe %v hash lookup %v", tc.hash, keys, bits, got, want)
				}
			}
		}
	}
}

func BenchmarkLayerBloomHash(b *testing.B) {
	key := bytes.Repeat([]byte{0xa5}, 96)
	keyString := string(key)
	for _, test := range []struct {
		name string
		fn   func() uint64
	}{
		{name: "bytes", fn: func() uint64 { return layerBloomHashBytes(key) }},
		{name: "string", fn: func() uint64 { return layerBloomHashString(keyString) }},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = test.fn()
			}
		})
	}
}

func TestLayerBloomFalsePositiveRate(t *testing.T) {
	const keys = 4096
	bloom := newLayerBloom(keys)
	for i := 0; i < keys; i++ {
		bloom.addHash(layerBloomHashString(fmt.Sprintf("present-commitment-branch-%08x", i)))
	}
	falsePositives := 0
	const probes = 100000
	for i := 0; i < probes; i++ {
		if bloom.mayContainHash(layerBloomHashString(fmt.Sprintf("missing-commitment-branch-%08x", i))) {
			falsePositives++
		}
	}
	if rate := float64(falsePositives) / probes; rate > 0.05 {
		t.Fatalf("false-positive rate %.4f exceeds 0.05", rate)
	}
}

func BenchmarkLayerBloomProbe(b *testing.B) {
	bloom := newLayerBloom(4096)
	for i := 0; i < 4096; i++ {
		bloom.addHash(layerBloomHashString(fmt.Sprintf("present-commitment-branch-%08x", i)))
	}
	hashes := make([]uint64, 256)
	for i := range hashes {
		hashes[i] = layerBloomHashString(fmt.Sprintf("missing-commitment-branch-%08x", i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	var found bool
	for i := 0; i < b.N; i++ {
		found = bloom.mayContainHash(hashes[i&(len(hashes)-1)])
	}
	benchmarkLayerBloomProbeSink = found
}

func TestCommittedLayerBloomPreservesWritesDeletesAndLateBatch(t *testing.T) {
	b := New(nil)
	b.BeginBlock(common.Hash{0x01}, 1)
	if err := b.Put([]byte("present"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete([]byte("deleted")); err != nil {
		t.Fatal(err)
	}
	late := b.NewBatch()
	if err := late.Put([]byte("late"), []byte("batch")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()

	view := b.loadReadView()
	if len(view.layers) != 1 || view.layers[0].bloom.Load() == nil {
		t.Fatalf("committed layer bloom missing: layers=%d", len(view.layers))
	}
	if got, err := b.GetNoCopy([]byte("present")); err != nil || string(got) != "value" {
		t.Fatalf("committed write = %q err=%v", got, err)
	}
	if ok, err := b.Has([]byte("deleted")); err != nil || ok {
		t.Fatalf("committed tombstone: ok=%v err=%v", ok, err)
	}

	// A batch may publish into its captured layer after promotion. Its key must
	// be added before the map mutation so the already-published filter cannot
	// hide the new value.
	if err := late.Write(); err != nil {
		t.Fatal(err)
	}
	if got, err := b.GetNoCopy([]byte("late")); err != nil || string(got) != "batch" {
		t.Fatalf("late committed-layer write = %q err=%v", got, err)
	}
	if bloom := view.layers[0].bloom.Load(); !bloom.mayContainHash(layerBloomHashString("late")) {
		t.Fatal("late committed-layer key absent from bloom")
	}
}

func TestCommittedLayerBloomSegmentPreservesLateBatch(t *testing.T) {
	b := New(nil)
	var late *bufferBatch
	for number := uint64(1); number <= layerBloomSegmentSize; number++ {
		b.BeginBlock(common.Hash{byte(number)}, number)
		if number == 1 {
			late = b.NewBatch().(*bufferBatch)
			if err := late.Put([]byte("late-segment-key"), []byte("late")); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Put([]byte(fmt.Sprintf("layer-%d", number)), []byte("value")); err != nil {
			t.Fatal(err)
		}
		b.CommitBlock()
	}
	view := b.loadReadView()
	segment := view.layers[len(view.layers)-1].segment.Load()
	if segment == nil || segment.first != view.layers[0] || segment.size != layerBloomSegmentSize {
		t.Fatal("complete committed-layer segment was not built")
	}
	if err := late.Write(); err != nil {
		t.Fatal(err)
	}
	if !segment.bloom.mayContainHash(layerBloomHashString("late-segment-key")) {
		t.Fatal("late batch key absent from committed-layer segment")
	}
	if got, err := b.GetNoCopy([]byte("late-segment-key")); err != nil || string(got) != "late" {
		t.Fatalf("late segment value = %q err=%v", got, err)
	}
}

func TestCommittedLayerBloomSegmentRejectsBrokenGroup(t *testing.T) {
	b := New(nil)
	var beforeHash common.Hash
	for number := uint64(1); number <= 2*layerBloomSegmentSize; number++ {
		hash := common.Hash{byte(number)}
		b.BeginBlock(hash, number)
		if number == layerBloomSegmentSize {
			beforeHash = hash
			if err := b.Put([]byte("before-broken-segment"), []byte("kept")); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Put([]byte(fmt.Sprintf("layer-%d", number)), []byte("value")); err != nil {
			t.Fatal(err)
		}
		b.CommitBlock()
	}
	// Remove an interior member of the second segment. Its last-layer marker
	// remains, but the first pointer no longer sits exactly segment.size entries
	// behind it, so lookup must not skip the preceding layer.
	b.DiscardBlock(common.Hash{byte(layerBloomSegmentSize + layerBloomSegmentSize/2)})
	if got, err := b.GetNoCopy([]byte("before-broken-segment")); err != nil || string(got) != "kept" {
		t.Fatalf("value before broken segment = %q err=%v", got, err)
	}
	if got := b.PendingBlocks(); len(got) != 2*layerBloomSegmentSize-1 || got[layerBloomSegmentSize-1] != beforeHash {
		t.Fatalf("unexpected committed topology after discard: len=%d", len(got))
	}
}

func BenchmarkCommittedLayerStackLookup(b *testing.B) {
	const layers = 2048
	makeLayers := func(withBloom bool) []*layer {
		out := make([]*layer, layers)
		for i := range out {
			l := newLayer(common.Hash{}, uint64(i+1))
			key := fmt.Sprintf("layer-key-%04d", i)
			s := l.shardForString(key)
			s.writes = map[string][]byte{key: []byte("value")}
			s.markFlag(layerShardFlagNonEmpty)
			if withBloom {
				l.buildBloom()
			}
			out[i] = l
		}
		return out
	}
	key := []byte("layer-key-0000") // oldest layer: worst-case full stack walk
	keyHash := layerBloomHashBytes(key)
	for _, test := range []struct {
		name        string
		withBloom   bool
		withSegment bool
	}{
		{name: "without-bloom", withBloom: false},
		{name: "with-bloom", withBloom: true},
		{name: "with-segment", withBloom: true, withSegment: true},
	} {
		stack := makeLayers(test.withBloom)
		if test.withSegment {
			for start := 0; start+layerBloomSegmentSize <= len(stack); start += layerBloomSegmentSize {
				buildLayerBloomSegment(stack[start : start+layerBloomSegmentSize])
			}
		}
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				value, found, tomb := lookupLayersNewest(stack, key, keyHash)
				if !found || tomb || string(value) != "value" {
					b.Fatal("lookup failed")
				}
			}
		})
	}
}

func BenchmarkBuildLayerBloomSegment(b *testing.B) {
	const keysPerLayer = 128
	layers := make([]*layer, layerBloomSegmentSize)
	for layerIndex := range layers {
		l := newLayer(common.Hash{}, uint64(layerIndex+1))
		for keyIndex := 0; keyIndex < keysPerLayer; keyIndex++ {
			key := fmt.Sprintf("layer-%04d-key-%04d", layerIndex, keyIndex)
			s := l.shardForString(key)
			if s.writes == nil {
				s.writes = make(map[string][]byte)
			}
			s.writes[key] = []byte("value")
		}
		l.buildBloom()
		layers[layerIndex] = l
	}
	b.ReportMetric(layerBloomSegmentSize*keysPerLayer, "keys/op")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		buildLayerBloomSegment(layers)
	}
}

func TestLayerKeyClassMaskSkipsAbsentFamiliesAndLazyHashZero(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	kvPrefix := []byte("kv3-")
	acctPrefix := []byte("state-account-latest-v1-")
	owner := common.AccountID{19: 0x42}
	slot := bytes.Repeat([]byte{0x11}, 32)
	kvKey := appendStateKVLatestKey(nil, kvPrefix, owner, 1, 2, slot)
	acctKey := append(append([]byte(nil), acctPrefix...), owner[:]...)
	if err := base.Put(kvKey, []byte("base-kv")); err != nil {
		t.Fatal(err)
	}
	if err := base.Put(acctKey, []byte("base-acct")); err != nil {
		t.Fatal(err)
	}

	buf := New(base)
	buf.SetMaxInflight(4)
	// Commit 2 full segments (16 layers) + 3 inflight layers containing ONLY
	// Commitment and BlockBody keys (no KVLatest or AccountLatest).
	for i := 1; i <= 2*layerBloomSegmentSize; i++ {
		buf.BeginBlock(bufHash(byte(i)), uint64(i))
		if err := buf.Put([]byte(fmt.Sprintf("state-commitment-domain-v1-%04d", i)), []byte("cm")); err != nil {
			t.Fatal(err)
		}
		if err := buf.Put([]byte(fmt.Sprintf("b-%04d", i)), []byte("blk")); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()
	}
	for i := 1; i <= 3; i++ {
		num := uint64(2*layerBloomSegmentSize + i)
		buf.BeginBlock(bufHash(byte(num)), num)
		if err := buf.Put([]byte(fmt.Sprintf("b-inflight-%d", i)), []byte("iblk")); err != nil {
			t.Fatal(err)
		}
	}

	kvBit := layerKeyClassBitBytes(kvKey)
	acctBit := layerKeyClassBitBytes(acctKey)
	commitBit := uint32(1) << uint32(rawdb.PhysicalKeyFamilyCommitment)
	bodyBit := uint32(1) << uint32(rawdb.PhysicalKeyFamilyBlockBody)

	view := buf.loadReadView()
	for idx, l := range view.layers {
		mask := l.keyClassMask.Load()
		if mask&layerKeyClassTracked == 0 {
			t.Fatalf("committed layer %d missing tracked bit", idx)
		}
		if mask&(commitBit|bodyBit) != (commitBit | bodyBit) {
			t.Fatalf("committed layer %d missing expected family bits: %08x", idx, mask)
		}
		if mask&(kvBit|acctBit) != 0 {
			t.Fatalf("committed layer %d unexpectedly set kv/acct bits: %08x", idx, mask)
		}
	}
	for _, segEnd := range []int{layerBloomSegmentSize - 1, 2*layerBloomSegmentSize - 1} {
		seg := view.layers[segEnd].segment.Load()
		if seg == nil || !seg.isReady() {
			t.Fatalf("segment ending at %d not ready", segEnd)
		}
		segMask := seg.keyClassMask.Load()
		if segMask&layerKeyClassTracked == 0 || segMask&(kvBit|acctBit) != 0 {
			t.Fatalf("segment ending at %d unexpected keyClassMask=%08x", segEnd, segMask)
		}
	}

	// Skipping every layer via keyClassMask must leave the probe uncomputed.
	if _, found, tomb, _, probe := lookupLayersNewestWithClass(view.layers, kvKey, kvBit, layerBloomProbe{}); found || tomb || probe.isValid() {
		t.Fatalf("expected class-mask skip without hashing: found=%v tomb=%v probe=%+v", found, tomb, probe)
	}
	if got, err := buf.GetNoCopyCachedStateKVLatest(kvPrefix, owner, 1, 2, slot); err != nil || string(got) != "base-kv" {
		t.Fatalf("kv base hit = (%q,%v)", got, err)
	}
	if got, err := buf.GetNoCopyCachedStateAccountLatest(acctPrefix, owner); err != nil || string(got) != "base-acct" {
		t.Fatalf("acct base hit = (%q,%v)", got, err)
	}

	// The first Bloom lookup must initialize a zero-value probe.
	buf.BeginBlock(bufHash(99), 99)
	if err := buf.Put(kvKey, []byte("overlay-kv")); err != nil {
		t.Fatal(err)
	}
	top := buf.loadReadView().inflight[len(buf.loadReadView().inflight)-1]
	top.buildBloom()
	if val, found, tomb, _, probe := top.lookupWithClass(kvKey, kvBit, layerBloomProbe{}); !found || tomb || string(val) != "overlay-kv" || !probe.isValid() {
		t.Fatalf("lazy hash lookup failed: val=%q found=%v tomb=%v probe=%+v", val, found, tomb, probe)
	}
	// A precomputed zero hash must survive the stack walk unchanged.
	zero := makeLayerBloomProbe(0)
	top.bloom.Load().addHash(0)
	if _, found, tomb, _, got := lookupLayersNewestWithClass([]*layer{top}, kvKey, kvBit, zero); !found || tomb || got != zero || !got.isValid() {
		t.Fatalf("zero hash lookup: found=%v tomb=%v probe=%+v", found, tomb, got)
	}

	// Exercise every mutator on a fresh tracked layer to verify unconditional
	// keyClassMask updates before map writes (even while bloom==nil && segment==nil).
	b2 := New(base)
	b2.BeginBlock(bufHash(101), 101)
	if err := b2.ApplyMutationBatch(1, len(acctKey), len("batch-acct"), func(int) ([]byte, []byte, bool) {
		return acctKey, []byte("batch-acct"), false
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := b2.GetNoCopyCachedStateAccountLatest(acctPrefix, owner); err != nil || string(got) != "batch-acct" {
		t.Fatalf("applyMutationBatchInto lookup = (%q,%v)", got, err)
	}
	batch := b2.NewBatch()
	if err := batch.Put(kvKey, []byte("ethdb-batch-kv")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	if got, err := b2.GetNoCopyCachedStateKVLatest(kvPrefix, owner, 1, 2, slot); err != nil || string(got) != "ethdb-batch-kv" {
		t.Fatalf("Batch.Write lookup = (%q,%v)", got, err)
	}
	if err := b2.Delete(acctKey); err != nil {
		t.Fatal(err)
	}
	if _, err := b2.GetNoCopyCachedStateAccountLatest(acctPrefix, owner); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete lookup err = %v, want ErrNotFound", err)
	}
}

func TestLayerKeyClassPhysicalKeyParity(t *testing.T) {
	// Independent, linear reference for the pre-dispatch schema. Singletons
	// cannot match a longer key, and a bare 32-byte hash is never a KV row.
	exact := map[string]rawdb.PhysicalKeyFamily{
		"state-muhash3072-genesis-recipe-v1":      rawdb.PhysicalKeyFamilyCommitment,
		"state-muhash3072-head-v1":                rawdb.PhysicalKeyFamilyCommitment,
		"state-muhash3072-restore-in-progress-v1": rawdb.PhysicalKeyFamilyCommitment,
		"state-muhash3072-unwind-cleanup-v1":      rawdb.PhysicalKeyFamilyCommitment,
		"LastBlock":                               rawdb.PhysicalKeyFamilyChainMetadata,
		"LastSolidBlock":                          rawdb.PhysicalKeyFamilyChainMetadata,
		"total-tx-count":                          rawdb.PhysicalKeyFamilyChainMetadata,
		"execution-safety-incident-v1":            rawdb.PhysicalKeyFamilyChainMetadata,
		"execution-safety-qualified-v1":           rawdb.PhysicalKeyFamilyChainMetadata,
	}
	prefixes := map[string]rawdb.PhysicalKeyFamily{
		"state-commitment-domain-v1-":  rawdb.PhysicalKeyFamilyCommitment,
		"state-account-latest-v1-":     rawdb.PhysicalKeyFamilyAccountLatest,
		"kv3-":                         rawdb.PhysicalKeyFamilyKVLatest,
		"state-kv-generation-v2-":      rawdb.PhysicalKeyFamilyKVGeneration,
		"state-code-v1-":               rawdb.PhysicalKeyFamilyStateCode,
		"sp1-":                         rawdb.PhysicalKeyFamilyStoragePreimage,
		"state-tx-range-v1-":           rawdb.PhysicalKeyFamilyStateTxRange,
		"state-changeset-v2-":          rawdb.PhysicalKeyFamilyStateChangeSet,
		"state-change-posting-v4-":     rawdb.PhysicalKeyFamilyStateChangeIndex,
		"state-change-keys-v3-":        rawdb.PhysicalKeyFamilyStateChangeIndex,
		"state-history-index-meta-v1-": rawdb.PhysicalKeyFamilyStateChangeIndex,
		"call-trace-block-v1-":         rawdb.PhysicalKeyFamilyStateChangeIndex,
		"call-trace-posting-v1-":       rawdb.PhysicalKeyFamilyStateChangeIndex,
		"call-trace-meta-v1-":          rawdb.PhysicalKeyFamilyStateChangeIndex,
		"sync-staged-block-v1-":        rawdb.PhysicalKeyFamilyStagedBody,
		"b-":                           rawdb.PhysicalKeyFamilyBlockBody,
		"tx-":                          rawdb.PhysicalKeyFamilyTransactionIndex,
		"ti-":                          rawdb.PhysicalKeyFamilyTransactionHistory,
		"tib-":                         rawdb.PhysicalKeyFamilyTransactionHistory,
		"bh-":                          rawdb.PhysicalKeyFamilyChainMetadata,
		"bnh-":                         rawdb.PhysicalKeyFamilyChainMetadata,
		"bsr-":                         rawdb.PhysicalKeyFamilyChainMetadata,
		"tps-":                         rawdb.PhysicalKeyFamilyChainMetadata,
		"stage-progress-v1-":           rawdb.PhysicalKeyFamilyChainMetadata,
	}
	reference := func(key string) rawdb.PhysicalKeyFamily {
		if family, ok := exact[key]; ok {
			return family
		}
		for prefix, family := range prefixes {
			if strings.HasPrefix(key, prefix) && !(family == rawdb.PhysicalKeyFamilyKVLatest && len(key) == common.HashLength) {
				return family
			}
		}
		return rawdb.PhysicalKeyFamilyOther
	}
	var seen [rawdb.PhysicalKeyFamilyCount]bool
	check := func(key string) {
		want := reference(key)
		seen[want] = true
		if got := rawdb.ClassifyPhysicalKeyString(key); got != want {
			t.Fatalf("ClassifyPhysicalKeyString(%q) = %d, want %d", key, got, want)
		}
		bit := uint32(1) << want
		if layerKeyClassBitString(key) != bit || layerKeyClassBitBytes([]byte(key)) != bit {
			t.Fatalf("layer class for %q does not match family %d", key, want)
		}
	}
	for _, rules := range []map[string]rawdb.PhysicalKeyFamily{exact, prefixes} {
		for key := range rules {
			check(key)
			check(key + "\x00\xff")
			for i := range len(key) {
				check(key[:i])
				check(key[:i] + "\xff" + key[i+1:])
			}
		}
	}
	for n := common.HashLength - 1; n <= common.HashLength+1; n++ {
		check("kv3-" + strings.Repeat("x", n-len("kv3-")))
	}
	check("dp-energy_fee")
	check("state-account-latest/custom")
	for i := range 256 {
		check(string([]byte{byte(i), 0, 0xff, '-'}))
	}
	for family, ok := range seen {
		if !ok {
			t.Fatalf("missing reference case for family %d", family)
		}
	}
}

type segmentTestPhase int

const (
	segmentCountBlocked segmentTestPhase = iota
	segmentScanning
	segmentPublished
)

// Each round promotes the eighth layer exactly once. Vary the range-delete
// timing so both scan-time detection and late invalidation are required.
func TestKeyClassMaskAndSegmentBuildConcurrentRace(t *testing.T) {
	for round := range 3 {
		for phase, name := range []string{"before-scan", "race-scan", "after-publish"} {
			t.Run(fmt.Sprintf("round-%d/%s", round, name), func(t *testing.T) {
				testKeyClassSegmentBuild(t, segmentTestPhase(phase))
			})
		}
	}
}

func testKeyClassSegmentBuild(t *testing.T, deleteAt segmentTestPhase) {
	disk := &storageFastpathMemoryStore{KeyValueStore: memorydb.New()}
	defer disk.Close()
	buf := New(disk)
	buf.SetMaxInflight(2)
	buf.SetBaseReadCacheSize(1 << 20)

	// Leave the last member inflight, with a newer active layer above it.
	for i := 1; i <= layerBloomSegmentSize; i++ {
		buf.BeginBlock(bufHash(byte(i)), uint64(i))
		if err := buf.Put([]byte(fmt.Sprintf("b-init-%02d", i)), []byte("init")); err != nil {
			t.Fatal(err)
		}
		if i < layerBloomSegmentSize {
			buf.CommitBlock()
		}
	}
	buf.BeginBlock(bufHash(50), 50)
	view := buf.loadReadView()
	layers := append(view.layers[:len(view.layers):len(view.layers)], view.inflight[0])
	active := view.inflight[1]
	for _, l := range layers {
		if l.segment.Load() != nil {
			t.Fatal("expected unsegmented layers before promotion")
		}
	}

	prefixes := rawdb.StateCommitmentSourcePrefixes()
	acctPrefix, kvPrefix := prefixes[0], prefixes[2]
	rangeKey := []byte("sp1-range-m")
	if err := disk.Put(rangeKey, []byte("masked")); err != nil {
		t.Fatal(err)
	}
	type sample struct {
		owner                       common.AccountID
		slot                        common.Hash
		kv, acct, cm, tx, ti, value []byte
	}
	var samples [48]sample
	for i := range samples {
		s := &samples[i]
		s.owner[19], s.slot[31] = byte(i), byte(i)
		s.kv = appendStateKVLatestKey(nil, kvPrefix, s.owner, 1, 2, s.slot[:])
		s.acct = append(bytes.Clone(acctPrefix), s.owner[:]...)
		s.cm = []byte(fmt.Sprintf("state-commitment-domain-v1-race-%03d", i))
		s.tx = []byte(fmt.Sprintf("tx-del-%03d", i))
		s.ti = []byte(fmt.Sprintf("ti-active-%03d", i))
		s.value = []byte(fmt.Sprintf("val-%03d", i))
		if err := disk.Put(s.tx, []byte("masked")); err != nil {
			t.Fatal(err)
		}
	}

	type reader interface {
		Get([]byte) ([]byte, error)
		GetNoCopyCachedStateKVLatest([]byte, common.AccountID, uint64, uint16, []byte) ([]byte, error)
		GetNoCopyCachedStateAccountLatest([]byte, common.AccountID) ([]byte, error)
	}
	check := func(r reader, n int, rangeDeleted bool) {
		for _, s := range samples[:n] {
			for _, key := range [][]byte{s.kv, s.acct, s.cm, s.ti} {
				if got, err := r.Get(key); err != nil || !bytes.Equal(got, s.value) {
					t.Errorf("%T.Get(%q) = (%q,%v), want %q", r, key, got, err, s.value)
				}
			}
			if _, err := r.Get(s.tx); !errors.Is(err, ErrNotFound) {
				t.Errorf("%T.Get(%q) = %v, want point tombstone", r, s.tx, err)
			}
			if got, err := r.GetNoCopyCachedStateKVLatest(kvPrefix, s.owner, 1, 2, s.slot[:]); err != nil || !bytes.Equal(got, s.value) {
				t.Errorf("%T KVLatest = (%q,%v), want %q", r, got, err, s.value)
			}
			if got, err := r.GetNoCopyCachedStateAccountLatest(acctPrefix, s.owner); err != nil || !bytes.Equal(got, s.value) {
				t.Errorf("%T AccountLatest = (%q,%v), want %q", r, got, err, s.value)
			}
		}
		if rangeDeleted {
			if _, err := r.Get(rangeKey); !errors.Is(err, ErrNotFound) {
				t.Errorf("%T.Get(%q) = %v, want range tombstone", r, rangeKey, err)
			}
		}
	}

	// Hold the count pass on a committed shard. Once the eighth layer has a
	// Bloom, CommitBlock owns Buffer.mu and cannot publish a segment yet.
	gate := &layers[layerBloomSegmentSize-2].shards[0].mu
	gate.Lock()
	committed := make(chan struct{})
	go func() {
		buf.CommitBlock()
		close(committed)
	}()
	locked := true
	defer func() {
		if locked {
			gate.Unlock()
		}
		<-committed
	}()
	storageWaitFor(t, "last layer promotion", func() bool {
		return layers[len(layers)-1].bloom.Load() != nil
	})

	// Synchronize the writers and reader at each phase. The reader checks
	// all previously completed writes while the next disjoint set lands.
	run := func(phase segmentTestPhase, from, to int) {
		var ready, done sync.WaitGroup
		start := make(chan struct{})
		launch := func(fn func()) {
			ready.Add(1)
			done.Go(func() {
				ready.Done()
				<-start
				fn()
			})
		}
		launch(func() {
			for i := from; i < to; i++ {
				s := &samples[i]
				buf.putIntoString(layers[i%len(layers)], string(s.kv), s.value)
				buf.deleteIntoString(layers[(i+1)%len(layers)], string(s.tx))
			}
		})
		launch(func() {
			for i := from; i < to; i++ {
				s := &samples[i]
				keys := [2][]byte{s.acct, s.cm}
				if err := buf.applyMutationBatchInto(layers[(i+2)%len(layers)], 2, len(s.acct)+len(s.cm), 2*len(s.value), func(idx int) ([]byte, []byte, bool) {
					return keys[idx], s.value, false
				}); err != nil {
					t.Error(err)
					return
				}
			}
		})
		launch(func() {
			for i := from; i < to; i++ {
				buf.putIntoString(active, string(samples[i].ti), samples[i].value)
			}
		})
		if deleteAt == phase {
			launch(func() {
				if err := buf.deleteRangeInto(layers[3], []byte("sp1-range-a"), []byte("sp1-range-z")); err != nil {
					t.Error(err)
				}
			})
		}
		launch(func() { check(buf, from, deleteAt < phase) })
		if phase == segmentScanning {
			// Release the scanner from the same barrier as the delayed writers.
			launch(gate.Unlock)
			locked = false
		}
		ready.Wait()
		close(start)
		done.Wait()
	}
	// Only touch layers 0..3 while the scanner is blocked on layer 6.
	run(segmentCountBlocked, 0, 1)
	check(buf, 1, deleteAt == segmentCountBlocked)
	run(segmentScanning, 1, len(samples)/2)
	<-committed
	seg := layers[len(layers)-1].segment.Load()
	rangeDeleted := deleteAt != segmentPublished
	if !seg.isReady() || seg.hasRangeDelete() != rangeDeleted {
		t.Fatalf("segment ready=%v, range delete=%v, want true/%v", seg.isReady(), seg.hasRangeDelete(), rangeDeleted)
	}
	check(buf, len(samples)/2, rangeDeleted)
	var lateCodeKey, lateCodeVal []byte
	if !rangeDeleted {
		// Propagate a previously absent key family while the ready segment still
		// uses its keyClassMask fast filter (before deleteRangeInto disables skipping).
		codeBit := uint32(1) << rawdb.PhysicalKeyFamilyStateCode
		if seg.keyClassMask.Load()&codeBit != 0 {
			t.Fatal("segment unexpectedly marked StateCode before any StateCode write")
		}
		lateCodeKey = rawdb.StateCodeKey(bufHash(0xee))
		lateCodeVal = []byte("late-code-val")
		buf.putIntoString(layers[2], string(lateCodeKey), lateCodeVal)
		if seg.keyClassMask.Load()&codeBit == 0 {
			t.Fatal("post-publication Put did not propagate StateCode bit to ready segment")
		}
		if got, err := buf.Get(lateCodeKey); err != nil || !bytes.Equal(got, lateCodeVal) {
			t.Fatalf("post-publication StateCode lookup before range delete = (%q, %v), want %q", got, err, lateCodeVal)
		}
	}
	run(segmentPublished, len(samples)/2, len(samples))
	if !seg.hasRangeDelete() {
		t.Fatal("range delete did not invalidate segment")
	}
	check(buf, len(samples), true)

	scope, err := buf.TryStorageReadScope(50)
	if err != nil || scope == nil {
		t.Fatalf("TryStorageReadScope = (%v,%v)", scope, err)
	}
	defer scope.Close()
	check(scope, len(samples), true)
	if lateCodeKey != nil {
		if got, err := scope.Get(lateCodeKey); err != nil || !bytes.Equal(got, lateCodeVal) {
			t.Fatalf("StorageReadScope post-publication StateCode lookup = (%q, %v), want %q", got, err, lateCodeVal)
		}
	}
}

func BenchmarkStorageReadScopeLayerLookupKeyClassMask(b *testing.B) {
	kvPrefix := []byte("kv3-")
	acctPrefix := []byte("state-account-latest-v1-")
	owner := common.AccountID{19: 0x07}
	targetSlot := bytes.Repeat([]byte{0x77}, 32)
	targetKVPhys := appendStateKVLatestKey(nil, kvPrefix, owner, 1, 2, targetSlot)
	targetAcctPhys := append(append([]byte(nil), acctPrefix...), owner[:]...)

	setup := func(b *testing.B, populateTargetClass bool, isAcct bool) (*StorageReadScope, func()) {
		disk := &storageFastpathMemoryStore{KeyValueStore: memorydb.New()}
		buf := New(disk)
		buf.SetMaxInflight(4)
		buf.SetBaseReadCacheSize(4 << 20)

		// Realistic mainnet stack: 19 committed layers (2 full 8-layer segments + 3 tail)
		// plus 4 inflight layers (bloom == nil).
		const committedCount = 19
		for i := 1; i <= committedCount; i++ {
			buf.BeginBlock(bufHash(byte(i)), uint64(i))
			_ = buf.Put([]byte(fmt.Sprintf("b-%06d", i)), []byte("block-body"))
			_ = buf.Put([]byte(fmt.Sprintf("state-commitment-domain-v1-%06d", i)), []byte("cm-val"))
			if populateTargetClass {
				if isAcct {
					other := common.AccountID{18: byte(i), 19: 0xfe}
					_ = buf.Put(append(append([]byte(nil), acctPrefix...), other[:]...), []byte("other-acct"))
				} else {
					otherSlot := make([]byte, 32)
					otherSlot[31] = byte(i)
					_ = buf.Put(appendStateKVLatestKey(nil, kvPrefix, owner, 1, 2, otherSlot), []byte("other-slot"))
				}
			}
			buf.CommitBlock()
		}
		for i := 1; i <= 4; i++ {
			num := uint64(committedCount + i)
			buf.BeginBlock(bufHash(byte(num)), num)
			_ = buf.Put([]byte(fmt.Sprintf("b-inflight-%06d", num)), []byte("block-body"))
			if populateTargetClass {
				if isAcct {
					other := common.AccountID{17: byte(i), 19: 0xfd}
					_ = buf.Put(append(append([]byte(nil), acctPrefix...), other[:]...), []byte("other-acct"))
				} else {
					otherSlot := make([]byte, 32)
					otherSlot[30] = byte(i)
					_ = buf.Put(appendStateKVLatestKey(nil, kvPrefix, owner, 1, 2, otherSlot), []byte("other-slot"))
				}
			}
		}

		scope, err := buf.TryStorageReadScope(committedCount + 4)
		if err != nil || scope == nil {
			b.Fatalf("TryStorageReadScope = (%v,%v)", scope, err)
		}
		// Seed baseReadCache so every lookup measures pure overlay-stack traversal + cache hit.
		c := scope.snapshot.view.baseReadCache
		phys := targetKVPhys
		if isAcct {
			phys = targetAcctPhys
		}
		val := bytes.Repeat([]byte{0xab}, 35)
		_, _, epoch, _ := c.getAtVersion(phys, scope.snapshot.cacheVersion)
		c.setSnapshotEntry(phys, val, false, epoch, scope.snapshot.cacheVersion)
		if _, ok := c.setSnapshotEntry(phys, val, false, epoch, scope.snapshot.cacheVersion); !ok {
			b.Fatal("cache seed rejected")
		}
		return scope, func() {
			_ = scope.Close()
			_ = disk.Close()
		}
	}

	b.Run("kv_latest/class_absent", func(b *testing.B) {
		scope, cleanup := setup(b, false, false)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			got, err := scope.GetNoCopyCachedStateKVLatest(kvPrefix, owner, 1, 2, targetSlot)
			if err != nil || len(got) != 35 {
				b.Fatalf("unexpected result: len=%d err=%v", len(got), err)
			}
		}
	})
	b.Run("kv_latest/class_present", func(b *testing.B) {
		scope, cleanup := setup(b, true, false)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			got, err := scope.GetNoCopyCachedStateKVLatest(kvPrefix, owner, 1, 2, targetSlot)
			if err != nil || len(got) != 35 {
				b.Fatalf("unexpected result: len=%d err=%v", len(got), err)
			}
		}
	})
	b.Run("account_latest/class_absent", func(b *testing.B) {
		scope, cleanup := setup(b, false, true)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			got, err := scope.GetNoCopyCachedStateAccountLatest(acctPrefix, owner)
			if err != nil || len(got) != 35 {
				b.Fatalf("unexpected result: len=%d err=%v", len(got), err)
			}
		}
	})
	b.Run("account_latest/class_present", func(b *testing.B) {
		scope, cleanup := setup(b, true, true)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			got, err := scope.GetNoCopyCachedStateAccountLatest(acctPrefix, owner)
			if err != nil || len(got) != 35 {
				b.Fatalf("unexpected result: len=%d err=%v", len(got), err)
			}
		}
	})
}
