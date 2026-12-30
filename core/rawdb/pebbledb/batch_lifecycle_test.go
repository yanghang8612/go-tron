package pebbledb

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/ethereum/go-ethereum/ethdb"
)

func mustSucceed(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openLifecycleDB(t *testing.T) *Database {
	t.Helper()
	db, err := New(t.TempDir(), 16, 32, "", false, Options{})
	mustSucceed(t, err)
	t.Cleanup(func() { mustSucceed(t, db.Close()) })
	return db
}

func TestFailedCommitDoesNotReattachPooledBuffer(t *testing.T) {
	dir := t.TempDir()
	raw := maintenanceTestPebble(t, dir, false)
	mustSucceed(t, raw.Close())
	db, err := New(dir, 16, 32, "", true, Options{})
	mustSucceed(t, err)
	defer db.Close()
	for _, size := range []int{64 << 10, 128 << 10, 256 << 10, 512 << 10, 1 << 20} {
		for _, grow := range []bool{true, false} {
			b := db.NewBatchWithSize(size).(*batch)
			initial := b.pooledData
			if initial == nil {
				t.Fatal("unpooled batch")
			}
			length := 1
			if grow {
				length = cap(initial) + 1
			}
			mustSucceed(t, b.Put([]byte("key"), make([]byte, length)))
			if sameBatchBacking(b.b.Repr(), initial) == grow {
				t.Fatal("unexpected growth")
			}
			if err := b.Write(); !errors.Is(err, pebble.ErrReadOnly) {
				t.Fatalf("commit error %v", err)
			}
			if b.pooledData != nil || b.pebbleData != nil {
				t.Fatal("ambiguous buffer ownership")
			}
			b.Reset()
			if grow && sameBatchBacking(b.b.Repr(), initial) {
				t.Fatal("detached buffer reattached")
			}
			b.Close()
			if b.b != nil {
				t.Fatal("closed wrapper retains pooled batch")
			}
			next := db.NewBatch()
			mustSucceed(t, next.Put([]byte("next"), []byte("v")))
			b.Close()
			if next.ValueSize() == 0 || next.(*batch).b.Count() != 1 {
				t.Fatal("second close reset another batch")
			}
			next.Close()
		}
	}
}

func TestOpenRangeIncludesBufferedKeysAndReplaysUnbounded(t *testing.T) {
	db := openLifecycleDB(t)
	dest := openLifecycleDB(t)
	huge := append(bytes.Clone(ethdb.MaximumKey), 1)
	beyond := append(bytes.Clone(huge), 1)
	mustSucceed(t, dest.Put(beyond, []byte("dest")))
	b := db.NewBatch().(*batch)
	defer b.Close()
	mustSucceed(t, b.Put(ethdb.MaximumKey, []byte("equal")))
	mustSucceed(t, b.PutString(string(huge), []byte("large")))
	mustSucceed(t, b.DeleteRange([]byte("a"), []byte("b")))
	mustSucceed(t, b.DeleteRange([]byte("c"), nil))
	mustSucceed(t, b.Put([]byte("d"), []byte("after")))
	mustSucceed(t, b.Replay(dest))
	mustSucceed(t, b.Write())
	for _, s := range []*Database{db, dest} {
		for _, key := range [][]byte{ethdb.MaximumKey, huge, beyond} {
			if ok, err := s.Has(key); err != nil || ok {
				t.Fatalf("surviving key: %v %v", ok, err)
			}
		}
		if ok, err := s.Has([]byte("d")); err != nil || !ok {
			t.Fatalf("later put %v %v", ok, err)
		}
	}
	b.Reset()
	mustSucceed(t, b.DeleteRange([]byte("a"), []byte("b")))
	mustSucceed(t, b.Replay(dest))
	if ok, err := dest.Has([]byte("d")); err != nil || !ok {
		t.Fatalf("reset retained open end: %v %v", ok, err)
	}
	mustSucceed(t, db.Close())
	if err := b.DeleteRange(nil, nil); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("closed db: %v", err)
	}
}

func TestOpenRangePropagatesBoundReadFailure(t *testing.T) {
	db, fail := NewFaultGetCursorTestDB(t, [][]byte{[]byte("x")}, [][]byte{[]byte("v")})
	b := db.NewBatch()
	defer b.Close()
	fail(true)
	defer fail(false)
	if err := b.DeleteRange([]byte("a"), nil); !errors.Is(err, errPointGetIO) || b.ValueSize() != 0 {
		t.Fatalf("bound error: %v size %d", err, b.ValueSize())
	}
}

func TestSnapshotPresenceAndJoinedMiss(t *testing.T) {
	db := openLifecycleDB(t)
	mustSucceed(t, db.Put([]byte("empty"), nil))
	snapshot, err := db.NewKeyValueSnapshot()
	mustSucceed(t, err)
	s := snapshot.(*keyValueSnapshot)
	defer s.Close()
	for _, r := range []interface {
		IsKeyNotFound(error) bool
		GetWithPresence([]byte) ([]byte, bool, error)
	}{db, s} {
		if !r.IsKeyNotFound(pebble.ErrNotFound) || r.IsKeyNotFound(errors.Join(pebble.ErrNotFound, io.ErrClosedPipe)) {
			t.Fatal("incorrect miss classification")
		}
		if got, ok, err := r.GetWithPresence([]byte("empty")); err != nil || !ok || len(got) != 0 {
			t.Fatalf("empty %x %v %v", got, ok, err)
		}
		if got, ok, err := r.GetWithPresence([]byte("absent")); err != nil || ok || got != nil {
			t.Fatalf("miss %x %v %v", got, ok, err)
		}
	}
	mustSucceed(t, s.Close())
	if _, ok, err := s.GetWithPresence(nil); ok || !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("closed %v %v", ok, err)
	}
}

func TestSnapshotIteratorOutlivesSnapshot(t *testing.T) {
	db := openLifecycleDB(t)
	mustSucceed(t, db.Put([]byte("x"), []byte("v")))
	s, err := db.NewKeyValueSnapshot()
	mustSucceed(t, err)
	it := s.NewIterator(nil, nil)
	defer it.Release()
	mustSucceed(t, s.Close())
	if closed := s.NewIterator(nil, nil); !errors.Is(closed.Error(), pebble.ErrClosed) {
		closed.Release()
		t.Fatal("iterator opened after snapshot close")
	}
	db.handleMu.Lock()
	handles := db.activeHandles
	db.handleMu.Unlock()
	if handles != 1 {
		t.Fatalf("iterator handles %d", handles)
	}
	done := make(chan error, 1)
	go func() { done <- db.Close() }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		db.handleMu.Lock()
		draining := db.handleClosed && db.handleDone != nil
		db.handleMu.Unlock()
		if draining {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("database did not wait for iterator")
		}
		runtime.Gosched()
	}
	if !it.Next() || string(it.Value()) != "v" {
		t.Fatalf("lost snapshot data %v", it.Error())
	}
	it.Release()
	mustSucceed(t, <-done)
}

func TestSnapshotIteratorRacesSnapshotClose(t *testing.T) {
	db := openLifecycleDB(t)
	for range 64 {
		s, err := db.NewKeyValueSnapshot()
		mustSucceed(t, err)
		var wg sync.WaitGroup
		wg.Go(func() {
			it := s.NewIterator(nil, nil)
			it.Release()
			if err := it.Error(); err != nil && !errors.Is(err, pebble.ErrClosed) {
				t.Error(err)
			}
		})
		mustSucceed(t, s.Close())
		wg.Wait()
	}
}

// A real Pebble merge operand makes the value's cleanup independently fallible.
type failingMergeCloser struct{}

func (failingMergeCloser) MergeNewer([]byte) error { return nil }
func (failingMergeCloser) MergeOlder([]byte) error { return nil }
func (failingMergeCloser) Finish(bool) ([]byte, io.Closer, error) {
	return []byte("v"), failingMergeCloser{}, nil
}
func (failingMergeCloser) Close() error { return io.ErrClosedPipe }

func TestPointAndIteratorCleanupErrors(t *testing.T) {
	p, err := pebble.Open(t.TempDir(), &pebble.Options{Merger: &pebble.Merger{Name: "test.closer", Merge: func([]byte, []byte) (pebble.ValueMerger, error) { return failingMergeCloser{}, nil }}})
	mustSucceed(t, err)
	db := &Database{db: p}
	defer db.Close()
	key := []byte("k")
	mustSucceed(t, p.Merge(key, []byte("v"), pebble.NoSync))
	view, err := db.NewPointReadView()
	mustSucceed(t, err)
	defer view.Close()
	snap, err := db.NewPointReadSnapshot()
	mustSucceed(t, err)
	defer snap.Close()
	cursor, err := snap.NewCursor(key)
	mustSucceed(t, err)
	defer cursor.Close()
	cb := func([]byte) error { return io.ErrUnexpectedEOF }
	_, curErr := cursor.View(key, cb)
	for _, err := range []error{db.View(key, cb), view.Get(key, cb), curErr} {
		if !errors.Is(err, io.ErrClosedPipe) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("lost callback or close error %v", err)
		}
	}
	kv, err := db.NewKeyValueSnapshot()
	mustSucceed(t, err)
	defer kv.Close()
	s := kv.(*keyValueSnapshot)
	it := s.NewIterator(nil, nil)
	if !it.Next() {
		it.Release()
		t.Fatal(it.Error())
	}
	it.Release()
	if !errors.Is(it.Error(), io.ErrClosedPipe) {
		t.Fatalf("iterator release %v", it.Error())
	}
	for _, seek := range []func([]byte, []byte) ([]byte, []byte, bool, error){s.SeekPrefix, s.SeekPrefixBefore, db.SeekPrefixBefore} {
		k, v, ok, err := seek(nil, nil)
		if k != nil || v != nil || ok || !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("false hit %x %x %v %v", k, v, ok, err)
		}
	}
}
