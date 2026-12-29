package blockbuffer

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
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

	// Verify base hits resolve cleanly and explicit hashComputed=false skips
	// hashing when all layers skip via keyClassMask.
	if _, found, tomb, _, _, hashComputed := lookupLayersNewestWithClass(view.layers, kvKey, kvBit, 0, false); found || tomb || hashComputed {
		t.Fatalf("expected class-mask skip without computing bloom hash: found=%v tomb=%v hashComputed=%v", found, tomb, hashComputed)
	}
	if got, err := buf.GetNoCopyCachedStateKVLatest(kvPrefix, owner, 1, 2, slot); err != nil || string(got) != "base-kv" {
		t.Fatalf("kv base hit = (%q,%v)", got, err)
	}
	if got, err := buf.GetNoCopyCachedStateAccountLatest(acctPrefix, owner); err != nil || string(got) != "base-acct" {
		t.Fatalf("acct base hit = (%q,%v)", got, err)
	}

	// Verify fast-path layerKeyClassBitString agrees with rawdb.ClassifyPhysicalKeyString
	// across every prefix including the 32-byte kv3- edge case.
	for _, sample := range []string{
		"",
		"kv3-short",
		"kv3-" + string(bytes.Repeat([]byte{'a'}, 28)), // exactly 32 bytes -> Other
		"kv3-" + string(bytes.Repeat([]byte{'a'}, 40)),
		"state-account-latest-v1-01234567890123456789",
		"state-kv-generation-v2-01234567890123456789",
		"state-commitment-domain-v1-abc",
		"b-12345",
		"tx-12345",
		"state-account-latest/custom",
	} {
		want := uint32(1) << uint32(rawdb.ClassifyPhysicalKeyString(sample))
		if got := layerKeyClassBitString(sample); got != want {
			t.Fatalf("layerKeyClassBitString(%q) = %08x, want %08x", sample, got, want)
		}
		if got := layerKeyClassBitBytes([]byte(sample)); got != want {
			t.Fatalf("layerKeyClassBitBytes(%q) = %08x, want %08x", sample, got, want)
		}
	}

	// Exercise explicit hash=0 with hashComputed=false vs hashComputed=true:
	// writing kvKey to an inflight layer, promoting it (building bloom), and
	// verifying lookupWithClass with (keyHash=0, hashComputed=false) computes
	// the real hash and finds the key even if caller passes 0.
	buf.BeginBlock(bufHash(99), 99)
	if err := buf.Put(kvKey, []byte("overlay-kv")); err != nil {
		t.Fatal(err)
	}
	top := buf.loadReadView().inflight[len(buf.loadReadView().inflight)-1]
	top.buildBloom()
	if val, found, tomb, _, _, hashComputed := top.lookupWithClass(kvKey, kvBit, 0, false); !found || tomb || string(val) != "overlay-kv" || !hashComputed {
		t.Fatalf("lazy hash lookup failed: val=%q found=%v tomb=%v hashComputed=%v", val, found, tomb, hashComputed)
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

// TestKeyClassMaskAndSegmentBuildConcurrentRace hammers concurrent point puts,
// deletes, applyMutationBatchInto, deleteRangeInto, buildLayerBloomSegment,
// and concurrent Buffer / StorageReadScope readers under -race to verify zero
// data races and zero false negatives.
func TestKeyClassMaskAndSegmentBuildConcurrentRace(t *testing.T) {
	disk := &storageFastpathMemoryStore{KeyValueStore: memorydb.New()}
	defer disk.Close()
	buf := New(disk)
	buf.SetMaxInflight(4)
	buf.SetBaseReadCacheSize(1 << 20)

	// Build an 8-layer committed stack + 1 active inflight layer.
	for i := 1; i <= layerBloomSegmentSize; i++ {
		buf.BeginBlock(bufHash(byte(i)), uint64(i))
		if err := buf.Put([]byte(fmt.Sprintf("b-init-%02d", i)), []byte("init")); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()
	}
	buf.BeginBlock(bufHash(50), 50)
	layers := buf.loadReadView().layers
	if len(layers) != layerBloomSegmentSize {
		t.Fatalf("committed layers = %d, want %d", len(layers), layerBloomSegmentSize)
	}

	kvPrefix := []byte("kv3-")
	acctPrefix := []byte("state-account-latest-v1-")
	const keysPerWorker = 48

	// Track keys whose writes have completed so readers can assert zero false
	// negatives for every already-published write.
	var publishedMu sync.RWMutex
	type publishedExpect struct {
		key        []byte
		val        []byte
		isKV       bool
		isAcct     bool
		owner      common.AccountID
		logicalKey []byte
	}
	var published []publishedExpect

	var stop atomic.Bool
	var writerWG sync.WaitGroup
	var bgWG sync.WaitGroup
	errCh := make(chan error, 16)
	reportErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	// Concurrent segment rebuilder racing against delayed writers on committed layers.
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		for !stop.Load() {
			buildLayerBloomSegment(layers)
		}
	}()

	// Writer 1: Put / Delete across multiple key families on interior committed layers.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; i < keysPerWorker; i++ {
			target := layers[i%layerBloomSegmentSize]
			owner := common.AccountID{18: 1, 19: byte(i)}
			logical := make([]byte, 32)
			logical[31] = byte(i)
			kvKey := appendStateKVLatestKey(nil, kvPrefix, owner, 1, 2, logical)
			val := []byte(fmt.Sprintf("kv-val-%03d", i))
			buf.putIntoString(target, string(kvKey), val)
			publishedMu.Lock()
			published = append(published, publishedExpect{
				key: kvKey, val: val, isKV: true, owner: owner, logicalKey: logical,
			})
			publishedMu.Unlock()

			// Delete a distinct key on another layer to exercise deleteIntoString.
			delKey := []byte(fmt.Sprintf("tx-del-%03d", i))
			buf.deleteIntoString(layers[(i+1)%layerBloomSegmentSize], string(delKey))
		}
	}()

	// Writer 2: applyMutationBatchInto mixing AccountLatest, Commitment, and BlockBody.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; i < keysPerWorker; i++ {
			target := layers[(i+2)%layerBloomSegmentSize]
			owner := common.AccountID{18: 2, 19: byte(i)}
			acctKey := append(append([]byte(nil), acctPrefix...), owner[:]...)
			acctVal := []byte(fmt.Sprintf("acct-val-%03d", i))
			cmKey := []byte(fmt.Sprintf("state-commitment-domain-v1-race-%03d", i))
			cmVal := []byte("cm")
			keys := [][]byte{acctKey, cmKey}
			vals := [][]byte{acctVal, cmVal}
			totalK := len(acctKey) + len(cmKey)
			totalV := len(acctVal) + len(cmVal)
			if err := buf.applyMutationBatchInto(target, 2, totalK, totalV, func(idx int) ([]byte, []byte, bool) {
				return keys[idx], vals[idx], false
			}); err != nil {
				reportErr(err)
				return
			}
			publishedMu.Lock()
			published = append(published, publishedExpect{
				key: acctKey, val: acctVal, isAcct: true, owner: owner,
			})
			publishedMu.Unlock()
		}
	}()

	// Writer 3: Put into active inflight layer + deleteRangeInto on a disjoint range.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; i < keysPerWorker; i++ {
			k := []byte(fmt.Sprintf("ti-active-%03d", i))
			v := []byte(fmt.Sprintf("ti-%03d", i))
			if err := buf.Put(k, v); err != nil {
				reportErr(err)
				return
			}
			publishedMu.Lock()
			published = append(published, publishedExpect{key: k, val: v})
			publishedMu.Unlock()
			if i == keysPerWorker/2 {
				if err := buf.deleteRangeInto(layers[3], []byte("sp1-range-a"), []byte("sp1-range-z")); err != nil {
					reportErr(err)
					return
				}
			}
		}
	}()

	// Readers: concurrently validate every published key has ZERO false negatives.
	for r := 0; r < 3; r++ {
		bgWG.Add(1)
		go func(id int) {
			defer bgWG.Done()
			for !stop.Load() {
				publishedMu.RLock()
				n := len(published)
				var sample publishedExpect
				if n > 0 {
					sample = published[(n-1+id)%n]
				}
				publishedMu.RUnlock()
				if n == 0 {
					continue
				}
				if sample.isKV {
					got, err := buf.GetNoCopyCachedStateKVLatest(kvPrefix, sample.owner, 1, 2, sample.logicalKey)
					if err != nil || !bytes.Equal(got, sample.val) {
						reportErr(fmt.Errorf("false negative KVLatest: got=(%q,%v) want=%q", got, err, sample.val))
						return
					}
				} else if sample.isAcct {
					got, err := buf.GetNoCopyCachedStateAccountLatest(acctPrefix, sample.owner)
					if err != nil || !bytes.Equal(got, sample.val) {
						reportErr(fmt.Errorf("false negative AccountLatest: got=(%q,%v) want=%q", got, err, sample.val))
						return
					}
				} else {
					got, err := buf.Get(sample.key)
					if err != nil || !bytes.Equal(got, sample.val) {
						reportErr(fmt.Errorf("false negative Get(%q): got=(%q,%v) want=%q", sample.key, got, err, sample.val))
						return
					}
				}
			}
		}(r)
	}

	writerWG.Wait()
	stop.Store(true)
	bgWG.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}

	// Exhaustive post-race check through Buffer AND StorageReadScope.
	scope, err := buf.TryStorageReadScope(50)
	if err != nil || scope == nil {
		t.Fatalf("TryStorageReadScope = (%v,%v)", scope, err)
	}
	defer scope.Close()
	for _, exp := range published {
		got, err := scope.Get(exp.key)
		if err != nil || !bytes.Equal(got, exp.val) {
			t.Fatalf("post-race StorageReadScope.Get(%q) = (%q,%v), want %q", exp.key, got, err, exp.val)
		}
		if exp.isKV {
			gotKV, err := scope.GetNoCopyCachedStateKVLatest(kvPrefix, exp.owner, 1, 2, exp.logicalKey)
			if err != nil || !bytes.Equal(gotKV, exp.val) {
				t.Fatalf("post-race StorageReadScope KVLatest = (%q,%v), want %q", gotKV, err, exp.val)
			}
		}
		if exp.isAcct {
			gotAcct, err := scope.GetNoCopyCachedStateAccountLatest(acctPrefix, exp.owner)
			if err != nil || !bytes.Equal(gotAcct, exp.val) {
				t.Fatalf("post-race StorageReadScope AccountLatest = (%q,%v), want %q", gotAcct, err, exp.val)
			}
		}
	}
	// Verify range delete on layers[3] masked sp1-range-m in base.
	if err := disk.Put([]byte("sp1-range-m"), []byte("masked")); err != nil {
		t.Fatal(err)
	}
	if _, err := scope.Get([]byte("sp1-range-m")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("post-race range-deleted key err = %v, want ErrNotFound", err)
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
