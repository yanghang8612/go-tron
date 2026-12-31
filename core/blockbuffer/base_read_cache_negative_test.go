package blockbuffer

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func assertNoPointersInType(t *testing.T, typ reflect.Type) {
	t.Helper()
	switch typ.Kind() {
	case reflect.Ptr, reflect.Slice, reflect.Map, reflect.String,
		reflect.Interface, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		t.Fatalf("type %s contains GC-scanned pointer kind %s", typ, typ.Kind())
	case reflect.Array:
		assertNoPointersInType(t, typ.Elem())
	case reflect.Struct:
		for i := 0; i < typ.NumField(); i++ {
			assertNoPointersInType(t, typ.Field(i).Type)
		}
	}
}

func makeTestStoragePhysicalKey(seed uint64, optimized bool) []byte {
	// 66B legacy ("kv3-" + 20B addr + 8B gen + 0x0100 + 32B row)
	// or 82B optimized ("kv3-" + 20B addr + 8B gen + 0x0100 + 48B row)
	n := 66
	if optimized {
		n = 82
	}
	key := make([]byte, n)
	copy(key[:4], "kv3-")
	binary.BigEndian.PutUint64(key[16:24], seed^0x9e3779b97f4a7c15)
	binary.BigEndian.PutUint64(key[24:32], 1) // generation 1
	key[32] = 0x01
	key[33] = 0x00
	binary.BigEndian.PutUint64(key[n-8:], seed)
	binary.BigEndian.PutUint64(key[n-16:n-8], seed*0xbf58476d1ce4e5b9+1)
	return key
}

func TestBaseReadCacheNegativeTypesAreNoscan(t *testing.T) {
	assertNoPointersInType(t, reflect.TypeOf(baseReadCacheNegEntry{}))
	assertNoPointersInType(t, reflect.TypeOf(baseReadCacheNegSet{}))
	if got := unsafe.Sizeof(baseReadCacheNegEntry{}); got != 96 {
		t.Fatalf("baseReadCacheNegEntry size = %d, want 96", got)
	}
	if got := unsafe.Sizeof(baseReadCacheNegSet{}); got != 424 {
		t.Fatalf("baseReadCacheNegSet size = %d, want 424", got)
	}
}

func TestBaseReadCacheNegativeBudget(t *testing.T) {
	for _, tc := range []struct {
		cacheMiB, setsPerShard, slots, reserveKiB int
	}{
		{128, 2048, 131072, 13568},
		{512, 8192, 524288, 54272},
		{1024, 16384, 1048576, 106 << 10},
		{2048, 32768, 2097152, 212 << 10},
		{4096, 32768, 2097152, 212 << 10},
	} {
		sets := baseReadCacheNegSetsPerShard(tc.cacheMiB << 20)
		slots := sets * baseReadCacheShardCount * baseReadCacheNegWays
		reserved := sets * baseReadCacheShardCount * int(unsafe.Sizeof(baseReadCacheNegSet{}))
		if sets != tc.setsPerShard || slots != tc.slots || reserved != tc.reserveKiB<<10 {
			t.Errorf("%d MiB: got %d sets/shard, %d slots, %d KiB reserved, want %d, %d, %d",
				tc.cacheMiB, sets, slots, reserved>>10, tc.setsPerShard, tc.slots, tc.reserveKiB)
		}
	}
}

func TestBaseReadCacheNegativeFingerprintParity(t *testing.T) {
	const sets = 128
	s := &baseReadCacheShard{negSets: make([]baseReadCacheNegSet, sets)}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range [][]byte{
		{0}, {'a', 0}, makeTestStoragePhysicalKey(1, false),
		makeTestStoragePhysicalKey(2, true), bytes.Repeat([]byte{0xff}, 88),
	} {
		h := fnv.New64a()
		_, _ = h.Write(key)
		want := h.Sum64()
		if want == 0 {
			want = 1
		}
		fp := baseReadCacheAdmissionFingerprint(key)
		strFP := baseReadCacheAdmissionFingerprintString(string(key))
		if fp != want || strFP != want {
			t.Fatalf("key %x: byte and string fingerprints = %x, %x, want %x", key, fp, strFP, want)
		}
		idx := uint32(want^(want>>29)) & (sets - 1)
		meta := uint64(len(key)) | uint64(uint16(want>>32))<<8
		set := &s.negSets[idx]
		for _, byString := range []bool{false, true} {
			if !s.insertNegLocked(key, fp, 7, true) || set.meta[0] != meta || set.slots[0].version != 7 {
				t.Fatalf("key %x: expected set %d, meta %#x, version 7", key, idx, meta)
			}
			if !s.lookupNegUnversionedRLocked(key, fp, false) ||
				!s.lookupNegExactVersionForRecheckRLocked(key, fp, 7) ||
				s.lookupNegExactVersionForRecheckRLocked(key, fp, 8) {
				t.Fatalf("key %x: unversioned or exact-version probe mismatch", key)
			}
			if match, valid, useful := s.lookupNegAtVersionDetailedRLocked(key, fp, 8, true, true); !match || !valid || !useful {
				t.Fatalf("key %x: version 8 should accept version 7 and consume the prefetch bit", key)
			}
			// A mismatched full key must fail even with the same set and tag.
			other := bytes.Clone(key)
			other[0] ^= 1
			if s.lookupNegUnversionedRLocked(other, fp, false) || s.deleteNegStringLocked(string(other), fp) {
				t.Fatalf("key %x: same-tag collision matched different key %x", key, other)
			}
			var removed bool
			if byString {
				removed = s.deleteNegStringLocked(string(key), strFP)
			} else {
				removed = s.deleteNegBytesLocked(key, fp)
			}
			if !removed || set.meta[0] != 0 || set.slots[0] != (baseReadCacheNegEntry{}) || set.clockBits.Load() != 0 || s.negEntries != 0 {
				t.Fatalf("key %x: deletion (string=%v) left a populated way", key, byString)
			}
		}
	}
}

func TestBaseReadCacheNegativeFallbackProbation(t *testing.T) {
	for _, tc := range []struct {
		name             string
		cacheMiB, keyLen int
	}{
		{"oversize", 4, 89},
		{"small_cache", 3, 66},
	} {
		for _, other := range []bool{false, true} {
			for _, missing := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/other=%v/missing=%v", tc.name, other, missing), func(t *testing.T) {
					checkBaseReadCacheFallbackProbation(t, tc.cacheMiB, tc.keyLen, other, missing)
				})
			}
		}
	}
}

func TestBaseReadCacheMissEpochSharesFingerprint(t *testing.T) {
	key := makeTestStoragePhysicalKey(321, true)
	t.Run("eligible", func(t *testing.T) {
		checkBaseReadCacheMissEpoch(t, 4, key, baseReadCacheAdmissionFingerprintString(string(key)))
	})
	t.Run("small_cache", func(t *testing.T) {
		checkBaseReadCacheMissEpoch(t, 3, key, 0)
	})
	t.Run("oversize", func(t *testing.T) {
		checkBaseReadCacheMissEpoch(t, 4, bytes.Repeat([]byte{0xab}, 89), 0)
	})
}

func checkBaseReadCacheMissEpoch(t *testing.T, cacheMiB int, key []byte, wantFP uint64) {
	t.Helper()
	c := newBaseReadCache(cacheMiB<<20, testCacheAdmissionPrefix)
	c.del(key) // distinguish a captured generation from an empty epoch
	consume := func([]byte, bool) error {
		t.Fatal("callback invoked on a miss")
		return nil
	}
	_, _, get := c.getWithEpoch(key)
	_, _, prefetch := c.getForPrefetchWithEpoch(key)
	_, _, snapshot, _ := c.getAtVersion(key, 0)
	_, _, probe, _ := c.probeAtVersionForPrefetch(key, 0)
	_, _, view, _ := c.viewWithEpoch(key, consume)
	_, _, _, _, scoped, _, _ := c.viewAtVersion(key, 0, consume)
	want := baseReadCacheEpoch{
		slot:        baseReadCacheInvalidationSlotBytes(key, len(c.invalidations)),
		value:       1,
		fingerprint: wantFP,
	}
	for name, epoch := range map[string]baseReadCacheEpoch{
		"get": get, "prefetch": prefetch, "snapshot": snapshot,
		"probe": probe, "view": view, "scoped": scoped,
	} {
		if epoch != want {
			t.Fatalf("%s epoch = %+v, want %+v", name, epoch, want)
		}
	}
	c.setFlushed(string(key), []byte("new"))
	if c.setMissingIfEpoch(key, get) || c.prefetchMissingIfEpoch(key, prefetch) {
		t.Fatal("a reused fingerprint allowed a stale fill across a flush")
	}
}

func checkBaseReadCacheFallbackProbation(t *testing.T, cacheMiB, keyLen int, other, missing bool) {
	c := newBaseReadCache(cacheMiB<<20, testCacheAdmissionPrefix)
	key := bytes.Repeat([]byte{0xab}, keyLen)
	if !other {
		copy(key, testCacheAdmissionPrefix)
	}
	s := &c.shards[baseReadCacheShardIndex(key)]
	if s.canStoreNegKey(key) {
		t.Fatal("expected map fallback")
	}
	if s.admitObservedWithFingerprint(0, other) {
		t.Fatal("uncomputed fingerprint matched an empty probation slot")
	}
	fp := baseReadCacheAdmissionFingerprint(key)
	table, untouched := s.admission, s.nonCommitmentAdmission
	if other {
		table, untouched = untouched, table
	}
	index := fp & uint64(len(table)-1)
	otherIndex := fp & uint64(len(untouched)-1)
	untouched[otherIndex] = fp
	for attempt := 1; attempt <= 2; attempt++ {
		_, found, epoch := c.getWithEpoch(key)
		if found || epoch.fingerprint != 0 {
			t.Fatalf("attempt %d: found=%v, epoch=%+v, want a miss without hashing", attempt, found, epoch)
		}
		var admitted bool
		if missing {
			admitted = c.setMissingIfEpoch(key, epoch)
		} else {
			_, admitted = c.setIfEpoch(key, []byte("v"), epoch)
		}
		if admitted != (attempt == 2) || untouched[otherIndex] != fp ||
			(attempt == 1 && table[index] != fp) || (attempt == 2 && table[index] != 0) {
			t.Fatalf("attempt %d: admitted=%v, probation=%x, opposite class=%x", attempt, admitted, table[index], untouched[otherIndex])
		}
	}
	entry := s.entries[string(key)]
	if entry == nil || (entry.value == nil) != missing || entry.nonCommitment != other || s.negEntries != 0 {
		t.Fatalf("wrong resident entry: %+v", entry)
	}
	if !s.admitObserved(key, !other) || s.admitObservedString(string(key), !other) || untouched[otherIndex] != 0 {
		t.Fatal("observed-only admission must consume the fingerprint once")
	}
	// A flush can supply the second observation for commitment keys only.
	c.del(key)
	_, _, epoch := c.getWithEpoch(key)
	if c.storeIfEpoch(key, []byte("old"), epoch) {
		t.Fatal("delete failed to reset probation")
	}
	c.setFlushed(string(key), []byte("new"))
	if got, found, _ := c.getWithEpoch(key); found == other || (found && string(got) != "new") {
		t.Fatalf("unexpected flush admission: found=%v value=%q", found, got)
	}
}

type countingAtomicKVReader struct {
	ethdb.KeyValueStore
	gets atomic.Int64
}

func (c *countingAtomicKVReader) Get(key []byte) ([]byte, error) {
	c.gets.Add(1)
	return c.KeyValueStore.Get(key)
}

func (c *countingAtomicKVReader) Has(key []byte) (bool, error) {
	c.gets.Add(1)
	return c.KeyValueStore.Has(key)
}

func (*countingAtomicKVReader) IsKeyNotFound(err error) bool { return err != nil }

func TestBaseReadCacheNegativeFirstHitAdmissionAndPositiveIsolation(t *testing.T) {
	mem := rawdb.NewMemoryDatabase()
	disk := &countingAtomicKVReader{KeyValueStore: mem}

	posKey := makeTestStoragePhysicalKey(1, false)
	posVal := bytes.Repeat([]byte{0xab}, 32)
	if err := mem.Put(posKey, posVal); err != nil {
		t.Fatal(err)
	}

	buf := New(disk)
	buf.SetBaseReadCacheSize(4 << 20) // enables negSets

	// Warm positive entry (two hits required for positive two-hit probation).
	for i := 0; i < 2; i++ {
		got, err := buf.GetNoCopyCached(posKey)
		if err != nil || !bytes.Equal(got, posVal) {
			t.Fatalf("positive read %d: got %x, err %v", i, got, err)
		}
	}
	getsAfterPosWarm := disk.gets.Load()

	// 1st foreground miss on both 66B legacy and 82B optimized keys must cache immediately.
	miss66 := makeTestStoragePhysicalKey(100, false)
	miss82 := makeTestStoragePhysicalKey(101, true)
	for _, mk := range [][]byte{miss66, miss82} {
		before := disk.gets.Load()
		if _, err := buf.GetNoCopyCached(mk); err == nil {
			t.Fatal("first miss err = nil, want not-found error")
		}
		if delta := disk.gets.Load() - before; delta != 1 {
			t.Fatalf("first miss disk gets = %d, want 1", delta)
		}
		// 2nd foreground miss MUST be served from negSets with 0 disk reads!
		before2 := disk.gets.Load()
		if _, err := buf.GetNoCopyCached(mk); err == nil {
			t.Fatal("cached miss err = nil, want not-found error")
		}
		if delta := disk.gets.Load() - before2; delta != 0 {
			t.Fatalf("second miss still hit disk %d times", delta)
		}
	}

	// Flood 20,000 distinct negative keys: positive entry in s.entries must NEVER be evicted.
	for i := uint64(1000); i < 21000; i++ {
		mk := makeTestStoragePhysicalKey(i, i&1 == 1)
		if _, err := buf.GetNoCopyCached(mk); err == nil {
			t.Fatalf("flood miss %d unexpectedly succeeded", i)
		}
	}
	beforePosCheck := disk.gets.Load()
	got, err := buf.GetNoCopyCached(posKey)
	if err != nil || !bytes.Equal(got, posVal) {
		t.Fatalf("positive entry after negative flood: got %x, err %v", got, err)
	}
	if disk.gets.Load() != beforePosCheck {
		t.Fatalf("negative flood evicted positive entry (disk gets %d -> %d, warm baseline %d)", beforePosCheck, disk.gets.Load(), getsAfterPosWarm)
	}
}

func TestBaseReadCacheNegativeExactKeyNoTrailingZeroAliasing(t *testing.T) {
	c := newBaseReadCache(4 << 20)
	// Two keys with identical non-zero bytes differing only by a trailing 0x00 byte
	// pack to identical [11]uint64 words, and MUST be distinguished by keyLen in meta!
	k65 := bytes.Repeat([]byte{0x42}, 65)
	k66 := append(bytes.Clone(k65), 0x00)

	_, _, ep65 := c.getWithEpoch(k65)
	if !c.setMissingIfEpoch(k65, ep65) {
		t.Fatal("failed to admit k65")
	}
	if val, ok, _ := c.getWithEpoch(k65); !ok || val != nil {
		t.Fatalf("k65 lookup = (%v, %v), want (nil, true)", val, ok)
	}
	if _, ok, _ := c.getWithEpoch(k66); ok {
		t.Fatal("trailing-zero key k66 falsely aliased negative entry k65")
	}

	// Keys > 88 bytes fall back cleanly without panicking or truncating.
	k96 := bytes.Repeat([]byte{0x77}, 96)
	for i := 0; i < 2; i++ {
		_, _, ep := c.getWithEpoch(k96)
		c.setMissingIfEpoch(k96, ep)
	}
	if val, ok, _ := c.getWithEpoch(k96); !ok || val != nil {
		t.Fatalf("96B fallback negative lookup = (%v, %v), want (nil, true)", val, ok)
	}
}

func TestBaseReadCacheNegativeOverlayFlushAndOversizedInvalidation(t *testing.T) {
	mem := rawdb.NewMemoryDatabase()
	disk := &countingAtomicKVReader{KeyValueStore: mem}
	buf := New(disk)
	buf.SetBaseReadCacheSize(4 << 20)

	key := makeTestStoragePhysicalKey(777, false)
	// 1. Confirm miss caches in negSets.
	if _, err := buf.GetNoCopyCached(key); err == nil {
		t.Fatal("initial miss unexpectedly succeeded")
	}

	// 2. Unflushed overlay Put shadows negSets; DiscardActive leaves negSets valid.
	buf.BeginBlock(common.Hash{1}, 1)
	if err := buf.Put(key, []byte("overlay-v1")); err != nil {
		t.Fatal(err)
	}
	if got, err := buf.GetNoCopyCached(key); err != nil || string(got) != "overlay-v1" {
		t.Fatalf("overlay shadow read = (%q, %v)", got, err)
	}
	buf.DiscardActive()
	beforeGets := disk.gets.Load()
	if _, err := buf.GetNoCopyCached(key); err == nil {
		t.Fatal("post-discard miss unexpectedly succeeded")
	}
	if disk.gets.Load() != beforeGets {
		t.Fatal("discarded overlay unnecessarily invalidated durable negSets entry")
	}

	// 3. Committed & flushed write MUST purge negSets immediately.
	buf.BeginBlock(common.Hash{2}, 1)
	if err := buf.Put(key, []byte("durable-v1")); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.FlushUpTo(1, mem); err != nil {
		t.Fatal(err)
	}
	if got, err := buf.GetNoCopyCached(key); err != nil || string(got) != "durable-v1" {
		t.Fatalf("post-flush read = (%q, %v), want durable-v1", got, err)
	}

	// 4. Oversized flushed write (> s.limit) on a cached negative key MUST ALSO purge negSets!
	bigKey := makeTestStoragePhysicalKey(888, false)
	if _, err := buf.GetNoCopyCached(bigKey); err == nil {
		t.Fatal("bigKey initial miss unexpectedly succeeded")
	}
	oversizedVal := bytes.Repeat([]byte{0xee}, 512<<10) // > per-shard limit (~220 KiB)
	buf.BeginBlock(common.Hash{3}, 2)
	if err := buf.Put(bigKey, oversizedVal); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.FlushUpTo(2, mem); err != nil {
		t.Fatal(err)
	}
	if got, err := buf.GetNoCopyCached(bigKey); err != nil || !bytes.Equal(got, oversizedVal) {
		t.Fatalf("post-oversized-flush read failed: len=%d err=%v", len(got), err)
	}
}

func TestBaseReadCacheNegativeVersionedSnapshotLinearizability(t *testing.T) {
	c := newBaseReadCache(4 << 20)
	key := makeTestStoragePhysicalKey(999, false)

	// Snapshot V0 captured when key ACTUALLY EXISTED on disk (version == 0).
	snapVer := c.version.Load()

	// Flush at V1 deletes key, and a live V1 reader records key as negative at version == 1.
	v1 := c.advanceVersion()
	_, _, ep := c.getWithEpoch(key)
	if !c.setMissingIfEpoch(key, ep) {
		t.Fatal("failed to record V1 negative entry")
	}

	// Pinned V0 snapshot reader MUST ignore V1 negative entry AND get cacheable=false!
	val, found, _, cacheable := c.getAtVersion(key, snapVer)
	if found || val != nil || cacheable {
		t.Fatalf("V0 getAtVersion against V1 neg entry = (val=%v, found=%v, cacheable=%v), want (nil, false, false)", val, found, cacheable)
	}
	cached, present, _, probeCacheable := c.probeAtVersionForPrefetch(key, snapVer)
	if cached || present || probeCacheable {
		t.Fatalf("V0 probeAtVersion against V1 neg entry = (%v, %v, %v), want (false, false, false)", cached, present, probeCacheable)
	}

	// Pinned V1 snapshot reader MUST hit the V1 negative entry!
	val1, found1, _, cacheable1 := c.getAtVersion(key, v1)
	if !found1 || val1 != nil || cacheable1 {
		t.Fatalf("V1 getAtVersion = (val=%v, found=%v, cacheable=%v), want (nil, true, false)", val1, found1, cacheable1)
	}
}

func TestBaseReadCacheNegativePrefetchUsefulAndClockProtection(t *testing.T) {
	c := newBaseReadCache(4 << 20)
	key := makeTestStoragePhysicalKey(2026, false)

	usefulBefore := baseReadCachePrefetchUsefulCounter.Snapshot().Count()
	_, _, ep := c.getForPrefetchWithEpoch(key)
	if !c.prefetchMissingIfEpoch(key, ep) {
		t.Fatal("prefetchMissingIfEpoch failed")
	}
	// Prefetch probe must NOT consume the prefetched bit.
	if _, ok, _ := c.getForPrefetchWithEpoch(key); !ok {
		t.Fatal("getForPrefetchWithEpoch missed prefetched negative slot")
	}
	if got := baseReadCachePrefetchUsefulCounter.Snapshot().Count() - usefulBefore; got != 0 {
		t.Fatalf("prefetch probe incremented useful_hits by %d, want 0", got)
	}
	// First foreground hit MUST increment useful_hits exactly once.
	if val, ok, _ := c.getWithEpoch(key); !ok || val != nil {
		t.Fatalf("foreground hit = (%v, %v)", val, ok)
	}
	if got := baseReadCachePrefetchUsefulCounter.Snapshot().Count() - usefulBefore; got != 1 {
		t.Fatalf("first foreground hit useful_hits delta = %d, want 1", got)
	}
	// Second foreground hit must not double-count useful_hits, and earns CLOCK credit.
	if _, ok, _ := c.getWithEpoch(key); !ok {
		t.Fatal("second foreground hit missed")
	}
	if got := baseReadCachePrefetchUsefulCounter.Snapshot().Count() - usefulBefore; got != 1 {
		t.Fatalf("second foreground hit useful_hits delta = %d, want 1", got)
	}

	// Find 6 cold keys mapping to the exact same (shard, setIdx) as key; CLOCK credit
	// on key must protect it across one-shot scan replacements!
	targetShard := baseReadCacheShardIndex(key)
	numSets := len(c.shards[targetShard].negSets)
	targetSet, _ := baseReadCacheNegIndexAndMetaFromFingerprint(baseReadCacheAdmissionFingerprint(key), len(key), numSets)
	colliding := 0
	for cand := uint64(3000); colliding < 5; cand++ {
		ck := makeTestStoragePhysicalKey(cand, false)
		if baseReadCacheShardIndex(ck) != targetShard {
			continue
		}
		if sIdx, _ := baseReadCacheNegIndexAndMetaFromFingerprint(baseReadCacheAdmissionFingerprint(ck), len(ck), numSets); sIdx == targetSet {
			_, _, cep := c.getWithEpoch(ck)
			c.setMissingIfEpoch(ck, cep)
			colliding++
		}
	}
	if _, ok, _ := c.getWithEpoch(key); !ok {
		t.Fatal("hot negative key with CLOCK credits was evicted by single-hit scan keys")
	}
}

func TestBaseReadCacheNegativeConcurrentRace(t *testing.T) {
	c := newBaseReadCache(4 << 20)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 1500; i++ {
				k := makeTestStoragePhysicalKey(uint64((i%128)+1), i%3 == 0)
				switch (id + i) % 5 {
				case 0:
					if _, ok, ep := c.getWithEpoch(k); !ok {
						c.setMissingIfEpoch(k, ep)
					}
				case 1:
					ver := c.version.Load()
					if _, ok, ep, cacheable := c.getAtVersion(k, ver); !ok && cacheable {
						c.setSnapshotEntry(k, nil, true, ep, ver)
					}
				case 2:
					_, _, ep := c.getForPrefetchWithEpoch(k)
					c.prefetchMissingIfEpoch(k, ep)
				case 3:
					c.setFlushed(string(k), []byte(fmt.Sprintf("v-%d", i)))
				case 4:
					c.del(k)
				}
			}
		}(g)
	}
	wg.Wait()
	c.clear()
	if got := c.stats().negEntries; got != 0 {
		t.Fatalf("negEntries after clear = %d, want 0", got)
	}
}

func TestBaseReadCacheNegativePrefetchSkewedShardSpillAndRecheck(t *testing.T) {
	mem := rawdb.NewMemoryDatabase()
	disk := &countingAtomicKVReader{KeyValueStore: mem}
	buf := New(disk)
	buf.SetBaseReadCacheSize(8 << 20) // 128 negSets/shard = 512 neg slots/shard

	// Construct 600 structured 38B permission-like keys that all land on the
	// exact same shard (identical length, tail 4B permission ID 0, and mid byte 0),
	// exceeding a single shard's 512 negSets capacity and causing 5+ way set collisions.
	const totalSkewed = 600
	keys := make([][]byte, totalSkewed)
	items := make([]baseReadCachePrefetchItem, totalSkewed)
	for i := 0; i < totalSkewed; i++ {
		k := make([]byte, 38)
		copy(k[:4], "kv3-")
		// Place varying bytes in [4..16] so key[19] (n/2) and tail [34..37] stay 0.
		binary.BigEndian.PutUint64(k[4:12], uint64(i+1)*0x9e3779b97f4a7c15)
		keys[i] = k
		_, _, ep := buf.baseReadCache.getForPrefetchWithEpoch(k)
		items[i] = baseReadCachePrefetchItem{key: k, epoch: ep, missing: true}
	}
	shard0 := baseReadCacheShardIndex(keys[0])
	for i := 1; i < totalSkewed; i++ {
		if got := baseReadCacheShardIndex(keys[i]); got != shard0 {
			t.Fatalf("key %d routed to shard %d, want %d", i, got, shard0)
		}
	}
	buf.baseReadCache.prefetchBatch(items)

	// Every single prefetched key (both negSets residents and s.entries spills)
	// MUST hit cache with 0 durable disk reads!
	getsBefore := disk.gets.Load()
	for i, k := range keys {
		if _, err := buf.GetNoCopyCached(k); err == nil {
			t.Fatalf("skewed key %d unexpectedly found", i)
		}
	}
	if delta := disk.gets.Load() - getsBefore; delta != 0 {
		t.Fatalf("skewed prefetch round-2 incurred %d disk reads, want 0", delta)
	}

	// Verify recheckPrefetch also hits negative entries installed in negSets.
	recheckKey := makeTestStoragePhysicalKey(424242, false)
	ver := buf.baseReadCache.version.Load()
	_, ok0, ep := buf.baseReadCache.getForPrefetchWithEpoch(recheckKey)
	if ok0 {
		t.Fatal("recheckKey unexpectedly cached before fill")
	}
	if !buf.baseReadCache.setMissingIfEpoch(recheckKey, ep) {
		t.Fatal("setMissingIfEpoch failed for recheckKey")
	}
	val, hit := buf.recheckPrefetch(buf.baseReadCache, recheckKey, ep, ver)
	if !hit || val != nil {
		t.Fatalf("recheckPrefetch against negSets = (%v, %v), want (nil, true)", val, hit)
	}
}

func BenchmarkBaseReadCacheNegativeHit(b *testing.B) {
	c := newBaseReadCache(16 << 20)
	key := makeTestStoragePhysicalKey(42, false)
	_, _, ep := c.getWithEpoch(key)
	c.setMissingIfEpoch(key, ep)
	ver := c.version.Load()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, found, _, _ := c.getAtVersion(key, ver)
		if !found {
			b.Fatal("unexpected miss")
		}
	}
}
