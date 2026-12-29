package blockbuffer

import (
	"bytes"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func collectRangeDeleteIterator(t *testing.T, it ethdb.Iterator) map[string]string {
	t.Helper()
	defer it.Release()
	got := make(map[string]string)
	for it.Next() {
		got[string(it.Key())] = string(it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestBufferDeleteRangeMasksBaseAndPreservesLaterWrites(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	for key, value := range map[string]string{
		"aa": "base-aa",
		"ab": "base-ab",
		"ac": "base-ac",
		"ba": "base-ba",
	} {
		if err := base.Put([]byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}

	buffer := New(base)
	buffer.BeginBlock(bufHash(1), 1)
	if err := buffer.Put([]byte("ab"), []byte("before-range")); err != nil {
		t.Fatal(err)
	}
	if err := buffer.DeleteRange([]byte("a"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := buffer.Put([]byte("ac"), []byte("after-range")); err != nil {
		t.Fatal(err)
	}

	mustNotFound(t, buffer, []byte("aa"))
	mustNotFound(t, buffer, []byte("ab"))
	mustGet(t, buffer, []byte("ac"), []byte("after-range"))
	mustGet(t, buffer, []byte("ba"), []byte("base-ba"))
	if got := collectRangeDeleteIterator(t, buffer.NewIterator(nil, nil)); len(got) != 2 || got["ac"] != "after-range" || got["ba"] != "base-ba" {
		t.Fatalf("iterator after range delete = %#v", got)
	}

	buffer.CommitBlock()
	if err := buffer.Flush(base); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"aa", "ab"} {
		if ok, err := base.Has([]byte(key)); err != nil || ok {
			t.Fatalf("base.Has(%q) = (%v,%v), want false", key, ok, err)
		}
	}
	if got, err := base.Get([]byte("ac")); err != nil || !bytes.Equal(got, []byte("after-range")) {
		t.Fatalf("base.Get(ac) = (%q,%v)", got, err)
	}
}

func TestLayerViewDeleteRangeMasksOlderLayer(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	buffer := New(base)
	buffer.SetMaxInflight(2)

	buffer.BeginBlock(bufHash(1), 1)
	if err := buffer.Put([]byte("a-old"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	buffer.CommitBlock()

	buffer.BeginBlock(bufHash(2), 2)
	handle, ok := buffer.NewestInflight()
	if !ok {
		t.Fatal("missing in-flight layer")
	}
	view := buffer.ViewLayer(handle)
	if err := view.DeleteRange([]byte("a"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := view.Put([]byte("a-new"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	if _, err := view.Get([]byte("a-old")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("view.Get(a-old) err = %v, want not found", err)
	}
	if got, err := view.Get([]byte("a-new")); err != nil || !bytes.Equal(got, []byte("new")) {
		t.Fatalf("view.Get(a-new) = (%q,%v)", got, err)
	}
	mustNotFound(t, buffer, []byte("a-old"))
	mustGet(t, buffer, []byte("a-new"), []byte("new"))

	if err := buffer.CommitInflight(handle); err != nil {
		t.Fatal(err)
	}
	if err := buffer.Flush(base); err != nil {
		t.Fatal(err)
	}
	if ok, err := base.Has([]byte("a-old")); err != nil || ok {
		t.Fatalf("base.Has(a-old) = (%v,%v), want false", ok, err)
	}
	if got, err := base.Get([]byte("a-new")); err != nil || !bytes.Equal(got, []byte("new")) {
		t.Fatalf("base.Get(a-new) = (%q,%v)", got, err)
	}
}

// TestDeleteRangeInvalidatesSiblingLayersInBloomSegment is a regression test
// for the sibling-layer segment skip bug: if an interior (or boundary) layer in
// a published 8-layer bloom segment receives a range delete, sibling layers
// still pointing at that segment (especially segment.last) must immediately
// observe hasRangeDeletes=true and never skip over the deleted range.
func TestDeleteRangeInvalidatesSiblingLayersInBloomSegment(t *testing.T) {
	for _, targetIdx := range []int{0, 3, layerBloomSegmentSize - 1} {
		t.Run("target_layer_"+string(rune('0'+targetIdx)), func(t *testing.T) {
			disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
			if err != nil {
				t.Fatal(err)
			}
			defer disk.Close()

			targetKey := []byte("kv3-target-masked-by-range-delete-0123456789abcdef")
			untouchedKey := []byte("zz-untouched-key")
			if err := disk.Put(targetKey, []byte("base-target")); err != nil {
				t.Fatal(err)
			}
			if err := disk.Put(untouchedKey, []byte("base-untouched")); err != nil {
				t.Fatal(err)
			}

			buffer := New(disk)
			buffer.SetBaseReadCacheSize(1 << 20)
			// Commit a full 8-layer segment containing only unrelated keys so
			// segment.bloom rejects targetKey and segment.keyClassMask does not
			// contain PhysicalKeyFamilyKVLatest.
			for i := 1; i <= layerBloomSegmentSize; i++ {
				buffer.BeginBlock(bufHash(byte(i)), uint64(i))
				unrelated := []byte("b-block-body-" + string(rune('a'+i)))
				if err := buffer.Put(unrelated, []byte("body")); err != nil {
					t.Fatal(err)
				}
				buffer.CommitBlock()
			}

			view := buffer.loadReadView()
			if len(view.layers) != layerBloomSegmentSize {
				t.Fatalf("committed layers = %d, want %d", len(view.layers), layerBloomSegmentSize)
			}
			seg := view.layers[layerBloomSegmentSize-1].segment.Load()
			if seg == nil || !seg.isReady() {
				t.Fatal("expected ready 8-layer bloom segment")
			}
			if seg.hasRangeDelete() {
				t.Fatal("fresh segment unexpectedly marked hasRangeDeletes")
			}
			if view.layers[targetIdx].segment.Load() != seg {
				t.Fatalf("layer %d not attached to shared segment", targetIdx)
			}

			// Warm baseReadCache before the range delete so we also verify
			// cache invalidation + segment invalidation together.
			mustGet(t, buffer, targetKey, []byte("base-target"))

			// Issue a range delete directly on targetIdx (e.g. interior layer 3)
			// while sibling layers (including segment.last) still point to seg.
			if err := buffer.deleteRangeInto(view.layers[targetIdx], []byte("kv3-"), []byte("kv4-")); err != nil {
				t.Fatal(err)
			}
			if !seg.hasRangeDelete() {
				t.Fatal("deleteRangeInto failed to mark shared segment hasRangeDeletes=true")
			}

			// All point-read paths (Buffer.Get, Has, GetNoCopy, ReadSnapshot,
			// and StorageReadScope) must observe the range delete tombstone.
			mustNotFound(t, buffer, targetKey)
			if has, err := buffer.Has(targetKey); err != nil || has {
				t.Fatalf("buffer.Has(targetKey) = (%v,%v), want (false,nil)", has, err)
			}
			if _, err := buffer.GetNoCopy(targetKey); !errors.Is(err, ErrNotFound) {
				t.Fatalf("buffer.GetNoCopy(targetKey) err = %v, want ErrNotFound", err)
			}
			mustGet(t, buffer, untouchedKey, []byte("base-untouched"))

			snap, err := buffer.NewReadSnapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()
			if _, err := snap.Get(targetKey); !errors.Is(err, ErrNotFound) {
				t.Fatalf("ReadSnapshot.Get(targetKey) err = %v, want ErrNotFound", err)
			}

			buffer.BeginBlock(bufHash(99), 99)
			scope, err := buffer.TryStorageReadScope(99)
			if err != nil || scope == nil {
				t.Fatalf("TryStorageReadScope = (%v,%v)", scope, err)
			}
			defer scope.Close()
			if _, err := scope.Get(targetKey); !errors.Is(err, ErrNotFound) {
				t.Fatalf("StorageReadScope.Get(targetKey) err = %v, want ErrNotFound", err)
			}
			if got, err := scope.Get(untouchedKey); err != nil || !bytes.Equal(got, []byte("base-untouched")) {
				t.Fatalf("StorageReadScope.Get(untouchedKey) = (%q,%v), want base-untouched", got, err)
			}
		})
	}
}
