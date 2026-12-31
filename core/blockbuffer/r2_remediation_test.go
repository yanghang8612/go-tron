package blockbuffer

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
)

func TestR2Batch1SnapshotClose(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	defer db.Close()
	key := []byte("key")
	if err := db.Put(key, key); err != nil {
		t.Fatal(err)
	}
	b := New(db)
	s, _, err := b.NewCommittedReadViewThroughDynamic(func() (uint64, bool) { return 1, true })
	if err != nil {
		t.Fatal(err)
	}
	it := s.NewIterator(nil, nil)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				v, err := s.Get(key)
				if err == nil && !bytes.Equal(v, key) || err != nil && !errors.Is(err, ErrSnapshotClosed) {
					t.Errorf("read %q: %v", v, err)
					return
				}
				j := s.NewIterator(nil, nil)
				j.Next()
				if e := j.Error(); e != nil && !errors.Is(e, ErrSnapshotClosed) {
					t.Error(e)
				}
				j.Release()
			}
		})
	}
	if err := s.Close(); err != nil {
		t.Error(err)
	}
	wg.Wait()
	if !it.Next() || !bytes.Equal(it.Key(), key) {
		t.Errorf("iterator lost its base: %v", it.Error())
	}
	it.Release()
	_, e1 := s.Get(key)
	_, _, e2 := s.GetWithPresence(key)
	_, e3 := s.Has(key)
	_, _, _, e4 := s.SeekPrefix(nil, nil)
	_, _, _, e5 := s.SeekDurablePrefix(nil, nil)
	closed := s.NewIterator(nil, nil)
	defer closed.Release()
	for _, e := range []error{e1, e2, e3, e4, e5, closed.Error()} {
		if !errors.Is(e, ErrSnapshotClosed) || s.IsKeyNotFound(e) {
			t.Fatalf("closed snapshot: %v", e)
		}
	}
}

func TestR2Batch1InvalidationAndDurableRewrite(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	defer db.Close()
	b := New(db)
	b.SetBaseReadCacheSize(1 << 20)
	key := []byte("k")
	c := b.baseReadCache
	version := c.version.Load()
	_, _, epoch, _ := c.getAtVersion(key, version)
	b.InvalidateBaseReadCacheKey(key)
	if c.version.Load() <= version {
		t.Fatal("key invalidation left old view current")
	}
	if _, ok := c.setSnapshotEntry(key, key, false, epoch, version); ok {
		t.Fatal("accepted stale fill")
	}
	c.setFlushed(string(key), key)
	if _, ok, _, _ := c.getAtVersion(key, version); ok {
		t.Fatal("old snapshot observed new fill")
	}
	b.BeginBlock(common.Hash{1}, 1)
	if err := b.Put(key, key); err != nil {
		t.Fatal(err)
	}
	for _, del := range []bool{false, true} {
		if err := b.MarkActiveWritesDurable(key); err != nil {
			t.Fatal(err)
		}
		var err error
		if del {
			err = b.Delete(key)
		} else {
			err = b.Put(key, []byte("changed"))
		}
		if err != nil {
			t.Fatal(err)
		}
		for i := range b.inflight[0].shards {
			if _, ok := b.inflight[0].shards[i].durableWrites[string(key)]; ok {
				t.Fatal("stale durable marker")
			}
		}
	}
	b.Discard()
}

func TestR2Batch1IdenticalDelayedDurableRewrite(t *testing.T) {
	b := New(nil)
	b.BeginBlock(common.Hash{1}, 1)
	key, value := []byte("meta/key"), []byte("value")
	if err := b.Put(key, value); err != nil {
		t.Fatal(err)
	}
	late := b.NewBatch()
	if err := late.Put(key, value); err != nil {
		t.Fatal(err)
	}
	if err := b.MarkActiveWritesDurable(key); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()
	l := b.layers[0]
	s := l.shardForBytes(key)
	if _, marked := s.durableWrites[string(key)]; !marked {
		t.Fatal("missing durable marker before delayed write")
	}
	if _, ok := l.ensurePrefixBucketSnapshot("meta/"); !ok {
		t.Fatal("could not publish snapshot")
	}
	if err := late.Write(); err != nil {
		t.Fatal(err)
	}
	if _, marked := s.durableWrites[string(key)]; marked || l.prefixSnap.Load() != nil {
		t.Fatal("byte-identical delayed rewrite retained durable marker or stale snapshot")
	}
}

func TestR2Batch1TraceBoundsGap(t *testing.T) {
	s := CallTraceBufferSnapshot{layers: []*LayerHistoryData{{BlockNum: 3}, {BlockNum: 4}, {BlockNum: 6}}}
	if from, to, ok := s.Bounds(); !ok || from != 3 || to != 4 {
		t.Fatalf("gap hidden in %d-%d", from, to)
	}
}
