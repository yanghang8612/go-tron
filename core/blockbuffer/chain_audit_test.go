package blockbuffer

import (
	"bytes"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// TestMarkWritesDurablePreservesMVCCSnapshotIsolation verifies CHAIN-07 part 1:
// a version-pinned ReadSnapshot / StorageReadScope opened BEFORE
// MarkActiveWritesDurable or MarkInflightWritesDurable must keep observing its
// pinned durable value (or miss) via baseReadCache.getAtVersion instead of
// seeing the newer value promoted into baseReadCache.
func TestMarkWritesDurablePreservesMVCCSnapshotIsolation(t *testing.T) {
	base, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	key := []byte("b-00000001")
	oldVal := []byte("old-canonical-block")
	newVal := []byte("new-reorg-block")
	if err := base.Put(key, oldVal); err != nil {
		t.Fatal(err)
	}

	buf := New(base)
	buf.SetMaxInflight(3)
	buf.SetBaseReadCacheSize(1 << 20)

	// Warm baseReadCache directly via Prefetch (Buffer.Get bypasses baseReadCache)
	// and assert oldVal is resident at version V0.
	gotWarm, err := buf.Prefetch(key)
	if err != nil || !bytes.Equal(gotWarm, oldVal) {
		t.Fatalf("Prefetch(%q) = %q, %v; want %q", key, gotWarm, err, oldVal)
	}
	v0 := buf.baseReadCache.version.Load()
	if cached, found, _, _ := buf.baseReadCache.getAtVersion(key, v0); !found || !bytes.Equal(cached, oldVal) {
		t.Fatalf("precondition: key not resident in baseReadCache: found=%v val=%q", found, cached)
	}

	// Open a version-pinned snapshot BEFORE the out-of-band durable write.
	snap, err := buf.NewReadSnapshot()
	if err != nil {
		t.Fatalf("NewReadSnapshot: %v", err)
	}
	defer snap.Close()
	snapVersion := snap.cacheVersion

	// Begin active layer, write newVal, simulate out-of-band durable write to base,
	// and call MarkActiveWritesDurable.
	buf.BeginBlock(common.BytesToHash([]byte{1}), 1)
	if err := buf.Put(key, newVal); err != nil {
		t.Fatal(err)
	}
	if err := base.Put(key, newVal); err != nil {
		t.Fatal(err)
	}
	if err := buf.MarkActiveWritesDurable(key); err != nil {
		t.Fatalf("MarkActiveWritesDurable: %v", err)
	}
	v1 := buf.baseReadCache.version.Load()
	if v1 <= snapVersion {
		t.Fatalf("baseReadCache version did not advance on MarkActiveWritesDurable: got %d, snap %d", v1, snapVersion)
	}

	// Pin-versioned cache lookup MUST bypass the newer promoted entry
	// (found=false, cacheable=false) rather than serving newVal to snapVersion!
	if cached, found, _, cacheable := buf.baseReadCache.getAtVersion(key, snapVersion); found || cached != nil || cacheable {
		t.Fatalf("MVCC cache isolation violated at snapVersion=%d: getAtVersion=(%q, found=%v, cacheable=%v), want (nil, false, false)",
			snapVersion, cached, found, cacheable)
	}
	// Current version lookup MUST observe the promoted newVal in baseReadCache.
	if cached, found, _, _ := buf.baseReadCache.getAtVersion(key, v1); !found || !bytes.Equal(cached, newVal) {
		t.Fatalf("promoted value missing at new version %d: found=%v val=%q want=%q", v1, found, cached, newVal)
	}
	// End-to-end snapshot read falls back to pinned Pebble snapshot and sees oldVal.
	gotSnap, err := snap.Get(key)
	if err != nil || !bytes.Equal(gotSnap, oldVal) {
		t.Fatalf("snap.Get = %q, %v; want %q", gotSnap, err, oldVal)
	}

	// Verify the exact same invariant for MarkInflightWritesDurable on a cached
	// miss sentinel AND verify StorageReadScope reads at its pinned version.
	missKey := []byte("tapos-0001")
	if _, err := buf.Prefetch(missKey); err != ErrNotFound {
		t.Fatalf("Prefetch(%q) err = %v, want ErrNotFound", missKey, err)
	}
	if cached, found, _, _ := buf.baseReadCache.getAtVersion(missKey, buf.baseReadCache.version.Load()); !found || cached != nil {
		t.Fatalf("precondition: miss sentinel not resident in baseReadCache: found=%v val=%q", found, cached)
	}

	// Snapshot opened BEFORE block 2 writes missKey.
	snap2, err := buf.NewReadSnapshot()
	if err != nil {
		t.Fatalf("NewReadSnapshot 2: %v", err)
	}
	defer snap2.Close()
	snap2Version := snap2.cacheVersion

	// Open block 2 (becomes inflight[1]), write missKey, then open block 3 as active
	// with a StorageReadScope pinned to pre-promotion durable base? Here snap2
	// already pins pre-promotion base; also verify getAtVersion on snap2Version.
	buf.BeginBlock(common.BytesToHash([]byte{2}), 2)
	h, ok := buf.NewestInflight()
	if !ok {
		t.Fatal("expected newest inflight handle")
	}
	if err := buf.Put(missKey, []byte("tapos-val")); err != nil {
		t.Fatal(err)
	}
	if err := base.Put(missKey, []byte("tapos-val")); err != nil {
		t.Fatal(err)
	}
	if err := buf.MarkInflightWritesDurable(h, missKey); err != nil {
		t.Fatalf("MarkInflightWritesDurable: %v", err)
	}
	v2 := buf.baseReadCache.version.Load()
	if v2 <= snap2Version {
		t.Fatalf("baseReadCache version did not advance on MarkInflightWritesDurable: got %d, snap2 %d", v2, snap2Version)
	}
	// Pinned snap2Version MUST bypass the newly promoted missKey entry.
	if cached, found, _, cacheable := buf.baseReadCache.getAtVersion(missKey, snap2Version); found || cached != nil || cacheable {
		t.Fatalf("MVCC cache isolation violated for missKey at snap2Version=%d: getAtVersion=(%q, found=%v, cacheable=%v), want (nil, false, false)",
			snap2Version, cached, found, cacheable)
	}
	// Current version MUST observe the promoted "tapos-val".
	if cached, found, _, _ := buf.baseReadCache.getAtVersion(missKey, v2); !found || !bytes.Equal(cached, []byte("tapos-val")) {
		t.Fatalf("promoted missKey missing at new version %d: found=%v val=%q", v2, found, cached)
	}
	if got, err := snap2.Get(missKey); err == nil {
		t.Fatalf("MVCC isolation violated for cached-miss key: snap2 saw %q, want not-found", got)
	}
}

// TestDiscardActiveInvalidatesDurableWrites verifies CHAIN-07 part 2:
// promoting keys with MarkActiveWritesDurable and then aborting the block via
// DiscardActive must evict those promoted entries from baseReadCache so
// cached readers (GetNoCopyCached / getAtVersion) observe durableVal from base.
func TestDiscardActiveInvalidatesDurableWrites(t *testing.T) {
	base := ethrawdb.NewMemoryDatabase()
	key := []byte("b-00000042")
	durableVal := []byte("durable-original")
	abortedVal := []byte("aborted-speculative")
	if err := base.Put(key, durableVal); err != nil {
		t.Fatal(err)
	}

	buf := New(base)
	buf.SetBaseReadCacheSize(1 << 20)

	// Admit durableVal into baseReadCache via Prefetch and assert residency.
	gotWarm, err := buf.Prefetch(key)
	if err != nil || !bytes.Equal(gotWarm, durableVal) {
		t.Fatalf("Prefetch = %q, %v; want %q", gotWarm, err, durableVal)
	}
	if cached, found, _, _ := buf.baseReadCache.getAtVersion(key, buf.baseReadCache.version.Load()); !found || !bytes.Equal(cached, durableVal) {
		t.Fatalf("precondition: durableVal not resident in baseReadCache: found=%v val=%q", found, cached)
	}

	buf.BeginBlock(common.BytesToHash([]byte{42}), 42)
	if err := buf.Put(key, abortedVal); err != nil {
		t.Fatal(err)
	}
	// Promote abortedVal into baseReadCache (without mutating base, simulating rolled-back state).
	if err := buf.MarkActiveWritesDurable(key); err != nil {
		t.Fatalf("MarkActiveWritesDurable: %v", err)
	}
	// Verify abortedVal IS actually resident in baseReadCache before DiscardActive.
	if cached, found, _, _ := buf.baseReadCache.getAtVersion(key, buf.baseReadCache.version.Load()); !found || !bytes.Equal(cached, abortedVal) {
		t.Fatalf("precondition: abortedVal not promoted into baseReadCache: found=%v val=%q", found, cached)
	}

	// Abort the active layer: MUST evict the promoted key from baseReadCache.
	buf.DiscardActive()

	if cached, found, _, _ := buf.baseReadCache.getAtVersion(key, buf.baseReadCache.version.Load()); found {
		t.Fatalf("stale promoted entry survived DiscardActive in baseReadCache: val=%q", cached)
	}

	// Cached read path (GetNoCopyCached) must miss cache and read durableVal from base.
	got, err := buf.GetNoCopyCached(key)
	if err != nil {
		t.Fatalf("GetNoCopyCached after DiscardActive: %v", err)
	}
	if !bytes.Equal(got, durableVal) {
		t.Fatalf("stale promoted cache entry survived DiscardActive via GetNoCopyCached: got %q, want %q", got, durableVal)
	}
}

// TestBufferedLayersBytesIncrementalInvariant verifies CHAIN-25:
// BufferedLayersBytes() equals the exact sum of l.approxBytes across all
// committed layers after every layer lifecycle operation.
func TestBufferedLayersBytesIncrementalInvariant(t *testing.T) {
	base := ethrawdb.NewMemoryDatabase()
	buf := New(base)
	buf.SetMaxInflight(3)

	assertInvariant := func(step string) {
		t.Helper()
		buf.mu.RLock()
		var want int64
		for _, l := range buf.layers {
			want += l.approxBytes.Load()
		}
		buf.mu.RUnlock()
		if got := buf.BufferedLayersBytes(); got != want {
			t.Fatalf("%s: BufferedLayersBytes() = %d, want exact sum %d", step, got, want)
		}
	}

	assertInvariant("initial")

	// BeginBlock + DiscardActive must not affect committedBytes.
	buf.BeginBlock(common.BytesToHash([]byte{1}), 1)
	_ = buf.Put([]byte("k1"), []byte("v1-payload"))
	assertInvariant("after BeginBlock 1")
	buf.DiscardActive()
	assertInvariant("after DiscardActive 1")

	// CommitBlock layers 1, 2, 3.
	for i := uint64(1); i <= 3; i++ {
		buf.BeginBlock(common.BytesToHash([]byte{byte(i)}), i)
		_ = buf.Put([]byte{byte('a' + i), 'k'}, bytes.Repeat([]byte{byte(i)}, int(i)*32))
		buf.CommitBlock()
		assertInvariant("after CommitBlock")
	}
	if buf.BufferedLayersBytes() <= 0 {
		t.Fatalf("expected positive BufferedLayersBytes after 3 commits, got %d", buf.BufferedLayersBytes())
	}

	// BeginBlock 4 & 5 in flight, CommitInflight 4, DiscardInflight 5.
	buf.BeginBlock(common.BytesToHash([]byte{4}), 4)
	h4, ok := buf.NewestInflight()
	if !ok {
		t.Fatal("missing h4")
	}
	_ = buf.Put([]byte("k4"), bytes.Repeat([]byte{4}, 100))
	buf.BeginBlock(common.BytesToHash([]byte{5}), 5)
	h5, ok := buf.NewestInflight()
	if !ok {
		t.Fatal("missing h5")
	}
	_ = buf.Put([]byte("k5"), bytes.Repeat([]byte{5}, 200))
	assertInvariant("after two inflight")

	if err := buf.CommitInflight(h4); err != nil {
		t.Fatalf("CommitInflight h4: %v", err)
	}
	assertInvariant("after CommitInflight 4")

	buf.DiscardInflight(h5)
	assertInvariant("after DiscardInflight 5")

	// DiscardBlock layer 3 (middle/tail).
	buf.DiscardBlock(common.BytesToHash([]byte{3}))
	assertInvariant("after DiscardBlock 3")

	// FlushUpTo layer 2 (flushes 1 and 2, leaves 4).
	if err := buf.FlushUpTo(2, base); err != nil {
		t.Fatalf("FlushUpTo 2: %v", err)
	}
	assertInvariant("after FlushUpTo 2")
	if buf.BufferedLayersBytes() <= 0 {
		t.Fatal("expected layer 4 bytes remaining after FlushUpTo 2")
	}

	// Flush remaining layer 4.
	if err := buf.Flush(base); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	assertInvariant("after Flush")
	if buf.BufferedLayersBytes() != 0 {
		t.Fatalf("expected 0 bytes after Flush, got %d", buf.BufferedLayersBytes())
	}

	// Commit two more and Discard all.
	buf.BeginBlock(common.BytesToHash([]byte{6}), 6)
	_ = buf.Put([]byte("k6"), []byte("val6"))
	buf.CommitBlock()
	buf.BeginBlock(common.BytesToHash([]byte{7}), 7)
	_ = buf.Put([]byte("k7"), []byte("val7"))
	buf.CommitBlock()
	assertInvariant("before Discard")
	buf.Discard()
	assertInvariant("after Discard")
	if buf.BufferedLayersBytes() != 0 {
		t.Fatalf("expected 0 bytes after Discard, got %d", buf.BufferedLayersBytes())
	}
}
