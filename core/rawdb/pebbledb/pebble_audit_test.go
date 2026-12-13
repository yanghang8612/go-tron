package pebbledb

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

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

	// Negative valueLen must fail closed and poison the batch before touching SetDeferred.
	b.Reset()
	if err := b.Put([]byte("before-neg"), []byte("ok")); err != nil {
		t.Fatalf("seed before negative valueLen: %v", err)
	}
	if err := b.PutValueFunc([]byte("neg-key"), -1, func(dst []byte) error { return nil }); err == nil {
		t.Fatal("expected error for negative valueLen")
	}
	if err := b.Write(); err == nil {
		t.Fatal("Write unexpectedly succeeded after negative valueLen")
	}
	if has, err := db.Has([]byte("before-neg")); err != nil || has {
		t.Fatalf("before-neg committed after negative valueLen: has=%v err=%v", has, err)
	}

	// A recovered reservation panic inside Pebble's SetDeferred (e.g. ErrBatchTooLarge
	// after Pebble has incremented batch count) must also poison the batch fail-closed.
	b.Reset()
	if err := b.Put([]byte("before-reserve-panic"), []byte("ok")); err != nil {
		t.Fatalf("seed before reservation panic: %v", err)
	}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = b.PutValueFunc([]byte("too-large"), 4<<30, func(dst []byte) error {
			return nil
		})
	}()
	if recovered == nil {
		t.Fatal("expected SetDeferred reservation panic for 4GiB valueLen")
	}
	if err := b.Write(); !errors.Is(err, errBatchPutValueFuncPanicked) {
		t.Fatalf("Write after SetDeferred reservation panic = %v, want %v", err, errBatchPutValueFuncPanicked)
	}
	if err := b.Put([]byte("after-reserve-panic"), []byte("v")); !errors.Is(err, errBatchPutValueFuncPanicked) {
		t.Fatalf("Put after SetDeferred reservation panic = %v, want %v", err, errBatchPutValueFuncPanicked)
	}
	if has, err := db.Has([]byte("before-reserve-panic")); err != nil || has {
		t.Fatalf("before-reserve-panic committed after reservation panic: has=%v err=%v", has, err)
	}
	b.Reset()
	if err := b.Put([]byte("recovered-after-reset"), []byte("ok")); err != nil {
		t.Fatalf("Put after Reset: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write after Reset: %v", err)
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
		wg.Add(5)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 20; i++ {
				it := db.NewIterator([]byte("p-"), []byte("000"))
				for it.Next() {
					_ = it.Key()
					_ = it.Value()
				}
				err := it.Error()
				it.Release()
				if err != nil && !errors.Is(err, pebble.ErrClosed) {
					t.Errorf("NewIterator unexpected err: %v", err)
					return
				}
			}
		}()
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

// TestDatabaseCloseWaitsForActiveIteratorWithoutDeadlockingNestedOps verifies
// STORAGE-03 iterator lifecycle safety:
//   - Close() waits for an active Database.NewIterator to Release() before
//     closing Pebble, so Pebble never sees a leaked iterator;
//   - while Close() is waiting on activeIters == 0, re-entrant Get / batch.Write
//     from the iterating goroutine succeed without deadlocking, and a nested
//     NewIterator returns pebble.ErrClosed immediately instead of blocking.
func TestDatabaseCloseWaitsForActiveIteratorWithoutDeadlockingNestedOps(t *testing.T) {
	db, err := New(t.TempDir(), 16, 16, "", false, Options{})
	if err != nil {
		t.Fatalf("open pebble db: %v", err)
	}
	for i := 0; i < 16; i++ {
		if err := db.Put([]byte(fmt.Sprintf("iter-%02d", i)), []byte("val")); err != nil {
			t.Fatal(err)
		}
	}

	it := db.NewIterator([]byte("iter-"), nil)
	if !it.Next() {
		it.Release()
		_ = db.Close()
		t.Fatalf("expected iterator to see rows, err=%v", it.Error())
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- db.Close()
	}()

	// Wait deterministically until Close() has entered Phase 1 (handleClosed=true).
	deadline := time.Now().Add(2 * time.Second)
	for {
		db.handleMu.Lock()
		waiting := db.handleClosed && db.handleDone != nil
		db.handleMu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			it.Release()
			t.Fatal("timed out waiting for Close() to enter handle-drain phase")
		}
		runtime.Gosched()
	}

	// Close must still be blocked until it.Release() runs.
	select {
	case err := <-closeDone:
		it.Release()
		t.Fatalf("Close() returned prematurely while iterator was active: err=%v", err)
	default:
	}

	// Re-entrant DB calls from the iterating goroutine must NOT deadlock.
	if val, err := db.Get([]byte("iter-00")); err != nil || string(val) != "val" {
		it.Release()
		t.Fatalf("nested Get while Close waits on iterator = %q/%v, want val/nil", val, err)
	}
	b := db.NewBatch()
	if err := b.Put([]byte("iter-written"), []byte("ok")); err != nil {
		b.Close()
		it.Release()
		t.Fatalf("nested batch Put: %v", err)
	}
	if err := b.Write(); err != nil {
		b.Close()
		it.Release()
		t.Fatalf("nested batch Write while Close waits on iterator: %v", err)
	}
	b.Close()

	// A nested NewIterator while Close is draining fails closed immediately.
	it2 := db.NewIterator([]byte("iter-"), nil)
	if !errors.Is(it2.Error(), pebble.ErrClosed) {
		it2.Release()
		it.Release()
		t.Fatalf("nested NewIterator while Close waits err = %v, want ErrClosed", it2.Error())
	}
	it2.Release()

	// Releasing the active iterator allows Close() to complete with nil error.
	it.Release()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() failed after iterator release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close() did not complete after iterator release")
	}
}

// TestDatabaseCloseWaitsForActiveSnapshotsAndViewsWithoutDeadlockingNestedOps
// covers STORAGE-03 snapshot/view re-entrancy safety: holding KeyValueSnapshot,
// PointReadSnapshot, or PointReadView while Database.Close() waits in Phase 1
// must NOT deadlock re-entrant Get, Stat, SyncKeyValue, or batch.Write calls,
// while nested handle creation immediately returns pebble.ErrClosed.
func TestDatabaseCloseWaitsForActiveSnapshotsAndViewsWithoutDeadlockingNestedOps(t *testing.T) {
	db, err := New(t.TempDir(), 16, 16, "", false, Options{})
	if err != nil {
		t.Fatalf("open pebble db: %v", err)
	}
	if err := db.Put([]byte("snap-k"), []byte("snap-v")); err != nil {
		t.Fatal(err)
	}

	kvSnap, err := db.NewKeyValueSnapshot()
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewKeyValueSnapshot: %v", err)
	}
	prSnap, err := db.NewPointReadSnapshot()
	if err != nil {
		_ = kvSnap.Close()
		_ = db.Close()
		t.Fatalf("NewPointReadSnapshot: %v", err)
	}
	prView, err := db.NewPointReadView()
	if err != nil {
		_ = prSnap.Close()
		_ = kvSnap.Close()
		_ = db.Close()
		t.Fatalf("NewPointReadView: %v", err)
	}

	// Also iterate inside kvSnap while Close() is waiting.
	snapIt := kvSnap.NewIterator([]byte("snap-"), nil)
	if !snapIt.Next() {
		snapIt.Release()
		_ = prView.Close()
		_ = prSnap.Close()
		_ = kvSnap.Close()
		_ = db.Close()
		t.Fatalf("snapshot iterator empty: err=%v", snapIt.Error())
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- db.Close()
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		db.handleMu.Lock()
		waiting := db.handleClosed && db.handleDone != nil
		db.handleMu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			snapIt.Release()
			_ = prView.Close()
			_ = prSnap.Close()
			_ = kvSnap.Close()
			t.Fatal("timed out waiting for Close() to enter Phase 1 handle drain")
		}
		runtime.Gosched()
	}

	select {
	case err := <-closeDone:
		snapIt.Release()
		_ = prView.Close()
		_ = prSnap.Close()
		_ = kvSnap.Close()
		t.Fatalf("Close() returned prematurely while snapshots/views were active: %v", err)
	default:
	}

	// Re-entrant DB calls from the snapshot owner must NOT deadlock.
	if v, err := db.Get([]byte("snap-k")); err != nil || string(v) != "snap-v" {
		t.Fatalf("re-entrant Get during Close wait = %q/%v", v, err)
	}
	if _, err := db.Stat(); err != nil {
		t.Fatalf("re-entrant Stat during Close wait: %v", err)
	}
	b := db.NewBatch()
	if err := b.Put([]byte("snap-after"), []byte("ok")); err != nil {
		b.Close()
		t.Fatalf("re-entrant batch Put: %v", err)
	}
	if err := b.Write(); err != nil {
		b.Close()
		t.Fatalf("re-entrant batch Write during Close wait: %v", err)
	}
	b.Close()
	if err := db.SyncKeyValue(); err != nil {
		t.Fatalf("re-entrant SyncKeyValue during Close wait: %v", err)
	}

	// Nested handle factories fail closed immediately without blocking.
	if _, err := db.NewKeyValueSnapshot(); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("nested NewKeyValueSnapshot err = %v, want ErrClosed", err)
	}
	if _, err := db.NewPointReadSnapshot(); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("nested NewPointReadSnapshot err = %v, want ErrClosed", err)
	}
	if _, err := db.NewPointReadView(); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("nested NewPointReadView err = %v, want ErrClosed", err)
	}
	nestedIt := db.NewIterator([]byte("snap-"), nil)
	if !errors.Is(nestedIt.Error(), pebble.ErrClosed) {
		nestedIt.Release()
		t.Fatalf("nested NewIterator err = %v, want ErrClosed", nestedIt.Error())
	}
	nestedIt.Release()

	// Closing all active handles lets Close() complete cleanly.
	snapIt.Release()
	if err := prView.Close(); err != nil {
		t.Fatalf("prView.Close: %v", err)
	}
	if err := prSnap.Close(); err != nil {
		t.Fatalf("prSnap.Close: %v", err)
	}
	if err := kvSnap.Close(); err != nil {
		t.Fatalf("kvSnap.Close: %v", err)
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() failed after releasing snapshots/views: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close() did not complete after releasing snapshots/views")
	}
}

// TestDatabaseViewCallbackReentrancyAndConcurrentHandleDoubleClose covers
// STORAGE-03's Database.View() callback re-entrancy and concurrent handle
// double-Close() safety under -race.
func TestDatabaseViewCallbackReentrancyAndConcurrentHandleDoubleClose(t *testing.T) {
	t.Run("viewCallbackDoesNotDeadlockClose", func(t *testing.T) {
		db, err := New(t.TempDir(), 16, 16, "", false, Options{})
		if err != nil {
			t.Fatalf("open pebble db: %v", err)
		}
		if err := db.Put([]byte("view-k"), []byte("view-v")); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}

		inView := make(chan struct{})
		closeQueued := make(chan struct{})
		closeDone := make(chan error, 1)
		viewErrCh := make(chan error, 1)

		go func() {
			viewErrCh <- db.View([]byte("view-k"), func(val []byte) error {
				if string(val) != "view-v" {
					return fmt.Errorf("unexpected view value %q", val)
				}
				close(inView)
				<-closeQueued
				if _, err := db.Stat(); err != nil {
					return fmt.Errorf("Stat inside View failed: %w", err)
				}
				if err := db.SyncKeyValue(); err != nil {
					return fmt.Errorf("SyncKeyValue inside View failed: %w", err)
				}
				return nil
			})
		}()

		<-inView
		go func() {
			closeDone <- db.Close()
		}()
		deadline := time.Now().Add(2 * time.Second)
		for {
			db.handleMu.Lock()
			waiting := db.handleClosed && db.handleDone != nil
			db.handleMu.Unlock()
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				close(closeQueued)
				t.Fatal("timed out waiting for Close() to enter Phase 1 while View is active")
			}
			runtime.Gosched()
		}
		close(closeQueued)

		select {
		case err := <-viewErrCh:
			if err != nil {
				t.Fatalf("View callback failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("View callback did not complete after releasing closeQueued")
		}
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close() failed after View returned: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close() did not complete after View returned")
		}
	})

	t.Run("concurrentHandleDoubleCloseRace", func(t *testing.T) {
		db, err := New(t.TempDir(), 16, 16, "", false, Options{})
		if err != nil {
			t.Fatalf("open pebble db: %v", err)
		}
		if err := db.Put([]byte("cc-k"), []byte("cc-v")); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		kvSnap, err := db.NewKeyValueSnapshot()
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		prSnap, err := db.NewPointReadSnapshot()
		if err != nil {
			_ = kvSnap.Close()
			_ = db.Close()
			t.Fatal(err)
		}
		prView, err := db.NewPointReadView()
		if err != nil {
			_ = prSnap.Close()
			_ = kvSnap.Close()
			_ = db.Close()
			t.Fatal(err)
		}

		const workers = 8
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				<-start
				if err := kvSnap.Close(); err != nil {
					t.Errorf("concurrent kvSnap.Close: %v", err)
				}
				if err := prSnap.Close(); err != nil {
					t.Errorf("concurrent prSnap.Close: %v", err)
				}
				if err := prView.Close(); err != nil {
					t.Errorf("concurrent prView.Close: %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()

		db.handleMu.Lock()
		active := db.activeHandles
		db.handleMu.Unlock()
		if active != 0 {
			t.Fatalf("activeHandles after concurrent double-Close = %d, want 0", active)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("db.Close after concurrent double-Close: %v", err)
		}
	})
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
	// Drain any previously pooled slabs in this size class so b1 -> Close -> b2
	// deterministically tests backing-array reuse from the channel pool.
	class, _, ok := batchBufferClass(size)
	if !ok {
		t.Fatalf("expected valid batch buffer class for size %d", size)
	}
	for {
		select {
		case <-batchBufferPools[class]:
		default:
			goto drained
		}
	}
drained:
	b1 := db.NewBatchWithSize(size).(*batch)
	if len(b1.pooledData) == 0 {
		b1.Close()
		t.Fatalf("expected pooledData for size %d", size)
	}
	ptr1 := &b1.pooledData[0]
	b1.Close()

	b2 := db.NewBatchWithSize(size).(*batch)
	if len(b2.pooledData) == 0 {
		b2.Close()
		t.Fatalf("expected pooledData for second batch size %d", size)
	}
	ptr2 := &b2.pooledData[0]
	b2.Close()
	if ptr1 != ptr2 {
		t.Fatalf("expected Close() to return slab %p to pool for immediate reuse, got %p", ptr1, ptr2)
	}

	// Measure allocation savings deterministically independent of -benchtime.
	const runs = 40
	closeAllocs := testing.AllocsPerRun(runs, func() {
		batch := db.NewBatchWithSize(size)
		if err := batch.Put([]byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		batch.Close()
	})
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)
	for i := 0; i < runs; i++ {
		batch := db.NewBatchWithSize(size)
		if err := batch.Put([]byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		batch.Close()
	}
	runtime.ReadMemStats(&mAfter)
	closeBytesPerOp := (mAfter.TotalAlloc - mBefore.TotalAlloc) / runs

	resetAllocs := testing.AllocsPerRun(runs, func() {
		batch := db.NewBatchWithSize(size)
		if err := batch.Put([]byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	})
	runtime.ReadMemStats(&mBefore)
	for i := 0; i < runs; i++ {
		batch := db.NewBatchWithSize(size)
		if err := batch.Put([]byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	}
	runtime.ReadMemStats(&mAfter)
	resetBytesPerOp := (mAfter.TotalAlloc - mBefore.TotalAlloc) / runs

	t.Logf("2MiB batch Close: %d B/op (%.1f allocs/op), ResetOnly: %d B/op (%.1f allocs/op)",
		closeBytesPerOp, closeAllocs, resetBytesPerOp, resetAllocs)
	if resetBytesPerOp < uint64(size*3/4) {
		t.Fatalf("expected ResetOnly to allocate >= %d B/op, got %d", size*3/4, resetBytesPerOp)
	}
	if closeBytesPerOp >= resetBytesPerOp/4 {
		t.Fatalf("expected Close() pool reuse to reduce B/op by >4x: Close=%d B/op vs ResetOnly=%d B/op",
			closeBytesPerOp, resetBytesPerOp)
	}
	if closeAllocs >= resetAllocs {
		t.Fatalf("expected Close() allocs/op (%.1f) < ResetOnly allocs/op (%.1f)", closeAllocs, resetAllocs)
	}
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
