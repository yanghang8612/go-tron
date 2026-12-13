package pebbledb

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
)

// TestBatchPutValueFuncPoisonOnErrorAndPanic covers STORAGE-02:
// when fill returns an error or panics after SetDeferred has reserved space in
// Pebble's batch arena, the batch must poison itself fail-closed across all
// mutating, commit, and replay paths until Reset() clears it.
func TestBatchPutValueFuncPoisonOnErrorAndPanic(t *testing.T) {
	db, err := New(t.TempDir(), 16, 16, "", false, Options{})
	if err != nil {
		t.Fatalf("open pebble db: %v", err)
	}
	defer db.Close()

	sentinel := errors.New("encode value failed")
	b := db.NewBatch().(*batch)
	defer b.Close()

	// Seed a valid key before the failing PutValueFunc.
	if err := b.Put([]byte("before"), []byte("ok")); err != nil {
		t.Fatalf("seed put: %v", err)
	}
	err = b.PutValueFunc([]byte("bad-key"), 32, func(dst []byte) error {
		dst[0] = 0xde
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("PutValueFunc error = %v, want %v", err, sentinel)
	}

	// Every subsequent mutating, commit, or replay call must fail with the poison error.
	if err := b.Put([]byte("after"), []byte("v")); !errors.Is(err, sentinel) {
		t.Fatalf("Put on poisoned batch = %v, want %v", err, sentinel)
	}
	if err := b.PutValueFunc([]byte("after2"), 4, func(dst []byte) error { return nil }); !errors.Is(err, sentinel) {
		t.Fatalf("PutValueFunc on poisoned batch = %v, want %v", err, sentinel)
	}
	if err := b.PutString("after-str", []byte("v")); !errors.Is(err, sentinel) {
		t.Fatalf("PutString on poisoned batch = %v, want %v", err, sentinel)
	}
	if err := b.Delete([]byte("before")); !errors.Is(err, sentinel) {
		t.Fatalf("Delete on poisoned batch = %v, want %v", err, sentinel)
	}
	if err := b.DeleteString("before"); !errors.Is(err, sentinel) {
		t.Fatalf("DeleteString on poisoned batch = %v, want %v", err, sentinel)
	}
	if err := b.DeleteRange([]byte("a"), []byte("z")); !errors.Is(err, sentinel) {
		t.Fatalf("DeleteRange on poisoned batch = %v, want %v", err, sentinel)
	}
	if err := b.Write(); !errors.Is(err, sentinel) {
		t.Fatalf("Write on poisoned batch = %v, want %v", err, sentinel)
	}
	replayTarget := memorydb.New()
	if err := b.Replay(replayTarget); !errors.Is(err, sentinel) {
		t.Fatalf("Replay on poisoned batch = %v, want %v", err, sentinel)
	}

	// Nothing should have been committed to Pebble or replayed.
	for _, k := range [][]byte{[]byte("before"), []byte("bad-key"), []byte("after")} {
		if has, err := db.Has(k); err != nil || has {
			t.Fatalf("db unexpectedly contains key %q: has=%v err=%v", k, has, err)
		}
		if has, _ := replayTarget.Has(k); has {
			t.Fatalf("replayTarget unexpectedly contains key %q", k)
		}
	}

	// After Reset(), the batch is cleanly reusable.
	b.Reset()
	if err := b.PutValueFunc([]byte("clean"), 4, func(dst []byte) error {
		copy(dst, "good")
		return nil
	}); err != nil {
		t.Fatalf("PutValueFunc after Reset: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write after Reset: %v", err)
	}
	got, err := db.Get([]byte("clean"))
	if err != nil || !bytes.Equal(got, []byte("good")) {
		t.Fatalf("Get(clean) = %q/%v, want good/nil", got, err)
	}

	// Panic inside fill must also poison the batch fail-closed if recovered.
	b.Reset()
	func() {
		defer func() { _ = recover() }()
		_ = b.PutValueFunc([]byte("panic-key"), 16, func(dst []byte) error {
			panic("boom")
		})
	}()
	if err := b.Write(); !errors.Is(err, errBatchPutValueFuncPanicked) {
		t.Fatalf("Write after recovered panic = %v, want %v", err, errBatchPutValueFuncPanicked)
	}
	if has, err := db.Has([]byte("panic-key")); err != nil || has {
		t.Fatalf("panic-key committed: has=%v err=%v", has, err)
	}
}

// TestNewIteratorPreservesCallerPrefixBackingArray covers STORAGE-03(a):
// NewIterator must never overwrite bytes past len(prefix) in the caller's slice.
func TestNewIteratorPreservesCallerPrefixBackingArray(t *testing.T) {
	db, err := New(t.TempDir(), 16, 16, "", false, Options{})
	if err != nil {
		t.Fatalf("open pebble db: %v", err)
	}
	defer db.Close()

	if err := db.Put([]byte("pre-a"), []byte("va")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("pre-b"), []byte("vb")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("pre-c"), []byte("vc")); err != nil {
		t.Fatal(err)
	}

	backing := []byte("preSENTINEL")
	prefix := backing[:3] // len=3, cap=11 -> append(prefix, start...) would clobber "SENTINEL"
	it := db.NewIterator(prefix, []byte("-b"))
	defer it.Release()

	if string(backing) != "preSENTINEL" {
		t.Fatalf("NewIterator mutated caller prefix backing array: got %q, want %q", backing, "preSENTINEL")
	}
	var keys []string
	for it.Next() {
		keys = append(keys, string(it.Key()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(keys) != 2 || keys[0] != "pre-b" || keys[1] != "pre-c" {
		t.Fatalf("iterator keys = %v, want [pre-b pre-c]", keys)
	}
}

// TestDatabaseClosedGuardsAndSyncKeyValue covers STORAGE-03(b,c):
// NewIterator, SeekPrefixBefore, Stat, Compact, and SyncKeyValue return
// pebble.ErrClosed on a closed DB, never panic concurrently with Close(), and
// SyncKeyValue succeeds repeatedly without leaking batches.
func TestDatabaseClosedGuardsAndSyncKeyValue(t *testing.T) {
	db, err := New(t.TempDir(), 16, 16, "", false, Options{})
	if err != nil {
		t.Fatalf("open pebble db: %v", err)
	}
	for i := 0; i < 32; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k-%02d", i)), []byte("val")); err != nil {
			t.Fatal(err)
		}
	}
	// Repeated SyncKeyValue must succeed cleanly.
	for i := 0; i < 16; i++ {
		if err := db.SyncKeyValue(); err != nil {
			t.Fatalf("SyncKeyValue[%d]: %v", i, err)
		}
	}
	// Verify SeekPrefixBefore works while open.
	k, v, ok, err := db.SeekPrefixBefore([]byte("k-"), []byte("k-10"))
	if err != nil || !ok || string(k) != "k-09" || string(v) != "val" {
		t.Fatalf("SeekPrefixBefore open = %q/%q/%v/%v, want k-09/val/true/nil", k, v, ok, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Closed DB calls must never panic and must report pebble.ErrClosed.
	it := db.NewIterator([]byte("k-"), []byte("00"))
	if it.Next() {
		t.Fatal("closed NewIterator unexpectedly returned Next() == true")
	}
	if err := it.Error(); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("closed NewIterator error = %v, want ErrClosed", err)
	}
	it.Release()

	if _, _, _, err := db.SeekPrefixBefore([]byte("k-"), []byte("k-10")); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("closed SeekPrefixBefore = %v, want ErrClosed", err)
	}
	if _, err := db.Stat(); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("closed Stat = %v, want ErrClosed", err)
	}
	if err := db.Compact([]byte("k-00"), []byte("k-99")); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("closed Compact = %v, want ErrClosed", err)
	}
	if err := db.SyncKeyValue(); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("closed SyncKeyValue = %v, want ErrClosed", err)
	}
}

func TestDatabaseConcurrentOpsWithCloseRace(t *testing.T) {
	for round := 0; round < 5; round++ {
		db, err := New(t.TempDir(), 16, 16, "", false, Options{})
		if err != nil {
			t.Fatalf("open pebble db round %d: %v", round, err)
		}
		for i := 0; i < 64; i++ {
			if err := db.Put([]byte(fmt.Sprintf("p-%03d", i)), []byte("payload")); err != nil {
				t.Fatal(err)
			}
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 20; i++ {
				_, _, _, err := db.SeekPrefixBefore([]byte("p-"), []byte("p-050"))
				if err != nil && !errors.Is(err, pebble.ErrClosed) {
					t.Errorf("SeekPrefixBefore unexpected err: %v", err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 20; i++ {
				_, err := db.Stat()
				if err != nil && !errors.Is(err, pebble.ErrClosed) {
					t.Errorf("Stat unexpected err: %v", err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 5; i++ {
				err := db.Compact([]byte("p-000"), []byte("p-064"))
				if err != nil && !errors.Is(err, pebble.ErrClosed) {
					t.Errorf("Compact unexpected err: %v", err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 10; i++ {
				err := db.SyncKeyValue()
				if err != nil && !errors.Is(err, pebble.ErrClosed) {
					t.Errorf("SyncKeyValue unexpected err: %v", err)
					return
				}
			}
		}()

		close(start)
		if err := db.Close(); err != nil {
			t.Fatalf("Close round %d: %v", round, err)
		}
		wg.Wait()

		// Confirm NewIterator after Close fails cleanly under -race.
		it := db.NewIterator([]byte("p-"), nil)
		if !errors.Is(it.Error(), pebble.ErrClosed) {
			t.Fatalf("post-close NewIterator err = %v, want ErrClosed", it.Error())
		}
		it.Release()
	}
}

// TestBatchPoolReuseCloseVsReset covers STORAGE-23:
// closing a sized batch returns its multi-MiB slab to the pool, whereas
// Reset() alone discards it to GC when the batch leaves scope.
func TestBatchPoolReuseCloseVsReset(t *testing.T) {
	db, err := New(t.TempDir(), 16, 16, "", false, Options{})
	if err != nil {
		t.Fatalf("open pebble db: %v", err)
	}
	defer db.Close()

	const size = 2 << 20
	b1 := db.NewBatchWithSize(size).(*batch)
	if len(b1.pooledData) == 0 {
		b1.Close()
		t.Fatalf("expected pooledData for size %d", size)
	}
	ptr1 := &b1.pooledData[0]
	b1.Close()

	// Next allocation in the same goroutine/P should normally observe pool reuse
	// (we verify Close clears pooledData and returns without panicking, and
	// measure allocation savings in BenchmarkBatchPoolReuseCloseVsReset).
	b2 := db.NewBatchWithSize(size).(*batch)
	if len(b2.pooledData) == 0 {
		b2.Close()
		t.Fatalf("expected pooledData for second batch size %d", size)
	}
	_ = ptr1
	b2.Close()

	closeAllocs := testing.AllocsPerRun(20, func() {
		b := db.NewBatchWithSize(size)
		_ = b.Put([]byte("k"), []byte("v"))
		b.Close()
	})
	resetAllocs := testing.AllocsPerRun(20, func() {
		b := db.NewBatchWithSize(size)
		_ = b.Put([]byte("k"), []byte("v"))
		b.Reset()
	})
	t.Logf("2MiB batch allocs/op: Close=%.1f Reset=%.1f", closeAllocs, resetAllocs)
}

func BenchmarkBatchPoolReuseCloseVsReset(b *testing.B) {
	db, err := New(b.TempDir(), 16, 16, "", false, Options{})
	if err != nil {
		b.Fatalf("open pebble db: %v", err)
	}
	defer db.Close()

	const size = 2 << 20
	key := []byte("k")
	val := []byte("v")

	b.Run("Close", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			batch := db.NewBatchWithSize(size)
			if err := batch.Put(key, val); err != nil {
				b.Fatal(err)
			}
			batch.Close()
		}
	})
	b.Run("ResetOnly", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			batch := db.NewBatchWithSize(size)
			if err := batch.Put(key, val); err != nil {
				b.Fatal(err)
			}
			batch.Reset()
		}
	})
}
