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
// pinned durable value (or miss) instead of seeing the newer value promoted
// into baseReadCache.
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
	buf.SetMaxInflight(2)
	buf.SetBaseReadCacheSize(1 << 20)

	// Populate baseReadCache (two-hit admission) with oldVal at version V0.
	for range 3 {
		got, err := buf.Get(key)
		if err != nil || !bytes.Equal(got, oldVal) {
			t.Fatalf("warm Get = %q, %v; want %q", got, err, oldVal)
		}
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
	if gotVer := buf.baseReadCache.version.Load(); gotVer <= snapVersion {
		t.Fatalf("baseReadCache version did not advance on MarkActiveWritesDurable: got %d, snap %d", gotVer, snapVersion)
	}

	// Version-pinned snapshot MUST still see oldVal (not newVal!).
	gotSnap, err := snap.Get(key)
	if err != nil {
		t.Fatalf("snap.Get: %v", err)
	}
	if !bytes.Equal(gotSnap, oldVal) {
		t.Fatalf("MVCC isolation violated after MarkActiveWritesDurable: snap saw %q, want %q", gotSnap, oldVal)
	}

	// Verify the same invariant for MarkInflightWritesDurable on a cached miss sentinel.
	missKey := []byte("tapos-0001")
	for range 3 {
		if _, err := buf.Get(missKey); err == nil {
			t.Fatalf("expected miss for %q", missKey)
		}
	}
	snap2, err := buf.NewReadSnapshot()
	if err != nil {
		t.Fatalf("NewReadSnapshot 2: %v", err)
	}
	defer snap2.Close()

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
	if got, err := snap2.Get(missKey); err == nil {
		t.Fatalf("MVCC isolation violated for cached-miss key: snap2 saw %q, want not-found", got)
	}
}

// TestDiscardActiveInvalidatesDurableWrites verifies CHAIN-07 part 2:
// promoting keys with MarkActiveWritesDurable and then aborting the block via
// DiscardActive must invalidate those promoted entries from baseReadCache.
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

	// Admit durableVal into baseReadCache.
	for range 3 {
		got, err := buf.Get(key)
		if err != nil || !bytes.Equal(got, durableVal) {
			t.Fatalf("warm Get = %q, %v; want %q", got, err, durableVal)
		}
	}

	buf.BeginBlock(common.BytesToHash([]byte{42}), 42)
	if err := buf.Put(key, abortedVal); err != nil {
		t.Fatal(err)
	}
	// Mark durable in baseReadCache (without mutating base, simulating rolled-back/aborted state).
	if err := buf.MarkActiveWritesDurable(key); err != nil {
		t.Fatalf("MarkActiveWritesDurable: %v", err)
	}

	// Abort the active layer.
	buf.DiscardActive()

	// Next read must miss the invalidated cache and read durableVal from base.
	got, err := buf.Get(key)
	if err != nil {
		t.Fatalf("Get after DiscardActive: %v", err)
	}
	if !bytes.Equal(got, durableVal) {
		t.Fatalf("stale promoted cache entry survived DiscardActive: got %q, want %q", got, durableVal)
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
