package blockbuffer

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestPrefetchBatchPebbleOverlayCacheAndExactMissing(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := disk.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, key := range []string{"a", "b", "c", "e", "empty"} {
		value := []byte("disk-" + key)
		if key == "empty" {
			value = []byte{}
		}
		if err := disk.Put([]byte(key), value); err != nil {
			t.Fatal(err)
		}
	}
	b := New(disk)
	b.SetBaseReadCacheSize(1 << 20)
	if _, err := b.Prefetch([]byte("c")); err != nil {
		t.Fatal(err)
	}
	b.BeginBlock(bufHash(1), 1)
	if err := b.Put([]byte("a"), []byte("overlay-a")); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()
	keys := [][]byte{[]byte("e"), []byte("b"), []byte("d"), []byte("a"), []byte("c"), []byte("e"), []byte("empty")}
	want := []string{"disk-e", "", "", "overlay-a", "disk-c", "disk-e", ""}
	seen := make([]int, len(keys))
	err = b.PrefetchBatch(keys, func(i int, value []byte, present bool, err error) error {
		seen[i]++
		if err != nil || present != (i != 1 && i != 2) || string(value) != want[i] {
			t.Fatalf("row %d = %q/%v/%v", i, value, present, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, n := range seen {
		if n != 1 {
			t.Fatalf("row %d visited %d times", i, n)
		}
	}
	for i, key := range keys {
		value, err := b.GetNoCopyCached(key)
		if i == 1 || i == 2 {
			if !b.IsKeyNotFound(err) {
				t.Fatalf("missing %q: %v", key, err)
			}
			continue
		}
		if err != nil || string(value) != want[i] {
			t.Fatalf("canonical %q: %q/%v", key, value, err)
		}
	}
	stop := errors.New("stop")
	calls := 0
	err = b.PrefetchBatch([][]byte{[]byte("uncached-1"), []byte("uncached-2")}, func(_ int, _ []byte, _ bool, _ error) error { calls++; return stop })
	if !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("cancel = %v/%d", err, calls)
	}
}

type prefetchSnapshotGate struct {
	ethdb.KeyValueStore
	before           bool
	started, release chan struct{}
	lookups          int
}

func (d *prefetchSnapshotGate) NewPointReadSnapshot() (pointread.Snapshot, error) {
	if d.before {
		close(d.started)
		<-d.release
	}
	s, err := d.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
	if !d.before {
		close(d.started)
		<-d.release
	}
	if err != nil {
		return nil, err
	}
	return &prefetchCountedSnapshot{s, &d.lookups}, nil
}

func TestPrefetchBatchFlushCannotPublishStaleSnapshot(t *testing.T) {
	for _, before := range []bool{false, true} {
		for _, deletion := range []bool{false, true} {
			t.Run(fmt.Sprintf("beforeSnapshot=%t/delete=%t", before, deletion), func(t *testing.T) {
				disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := disk.Close(); err != nil {
						t.Error(err)
					}
				}()
				key := prefetchTestStateKey()
				if err := disk.Put(key, []byte("old")); err != nil {
					t.Fatal(err)
				}
				gate := &prefetchSnapshotGate{KeyValueStore: disk, before: before, started: make(chan struct{}), release: make(chan struct{})}
				b := New(gate)
				b.SetBaseReadCacheSize(1 << 20)
				done := make(chan error, 1)
				go func() {
					done <- b.PrefetchBatch([][]byte{key}, func(_ int, value []byte, present bool, err error) error {
						want, wantPresent := "old", true
						if before {
							want, wantPresent = "new", !deletion
							if deletion {
								want = ""
							}
						}
						if err != nil || present != wantPresent || string(value) != want {
							return fmt.Errorf("pinned row = %q/%t/%v, want %q/%t", value, present, err, want, wantPresent)
						}
						return nil
					})
				}()
				<-gate.started
				b.BeginBlock(bufHash(1), 1)
				if deletion {
					err = b.Delete(key)
				} else {
					err = b.Put(key, []byte("new"))
				}
				if err != nil {
					t.Fatal(err)
				}
				b.CommitBlock()
				if err := b.FlushUpTo(1, disk); err != nil {
					t.Fatal(err)
				}
				if !before {
					// Offer a newer cache value to the older pinned snapshot.
					if _, err := b.Prefetch(key); err != nil && (!deletion || !b.IsKeyNotFound(err)) {
						t.Error(err)
					}
				}
				close(gate.release)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if gate.lookups != 1 {
					t.Fatalf("concurrent flush issued %d cursor views, want 1", gate.lookups)
				}
				value, err := b.GetNoCopyCached(key)
				if deletion {
					if !b.IsKeyNotFound(err) {
						t.Fatalf("deleted row resurrected: %q/%v", value, err)
					}
				} else if err != nil || string(value) != "new" {
					t.Fatalf("stale fill: %q/%v", value, err)
				}
			})
		}
	}
}

// Compare identical exact-key batches on real Pebble SSTs. Cache admission and
// copies are included; rebuilding the bounded cache between batches is not.
func BenchmarkStatePrefetchBatchPebble(b *testing.B) {
	disk, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := disk.Close(); err != nil {
			b.Error(err)
		}
	}()
	const rows = 32768
	keys := make([][]byte, rows)
	value := bytes.Repeat([]byte{0x73}, 192)
	batch := disk.NewBatch()
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("state-kv-latest-%08x", i))
		if err := batch.Put(keys[i], value); err != nil {
			b.Fatal(err)
		}
	}
	if err := batch.Write(); err != nil {
		b.Fatal(err)
	}
	if err := disk.Compact(nil, nil); err != nil {
		b.Fatal(err)
	}
	for _, size := range []int{128, 512} {
		for _, ordered := range []bool{false, true} {
			b.Run(fmt.Sprintf("rows=%d/batch=%t", size, ordered), func(b *testing.B) {
				buffer := New(disk)
				requests := make([][]byte, size)
				b.ReportAllocs()
				for n := 0; n < b.N; n++ {
					b.StopTimer()
					buffer.SetBaseReadCacheSize(1 << 20)
					for j := range requests {
						requests[j] = keys[(n*size+j*7919)%rows]
					}
					b.StartTimer()
					if ordered {
						err = buffer.PrefetchBatch(requests, func(_ int, _ []byte, present bool, err error) error {
							if !present && err == nil {
								return errors.New("missing benchmark row")
							}
							return err
						})
					} else {
						for _, key := range requests {
							if _, err = buffer.Prefetch(key); err != nil {
								break
							}
						}
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

type prefetchCountedSnapshot struct {
	pointread.Snapshot
	lookups *int
}

func (s *prefetchCountedSnapshot) NewCursor(prefix []byte) (pointread.Cursor, error) {
	cursor, err := s.Snapshot.NewCursor(prefix)
	if err != nil {
		return nil, err
	}
	return &prefetchCountedCursor{cursor, s.lookups}, nil
}

type prefetchCountedCursor struct {
	pointread.Cursor
	lookups *int
}

func (c *prefetchCountedCursor) View(key []byte, fn func([]byte) error) (bool, error) {
	(*c.lookups)++
	return c.Cursor.View(key, fn)
}

func prefetchTestStateKey() []byte {
	return append([]byte("state-code-v1-"), make([]byte, common.HashLength)...)
}

func TestPrefetchBatchRechecksSameSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		value                                 []byte
		fill, busyBefore, busyAfter, stateKey bool
		wantLookups                           int
	}{
		{name: "present", value: []byte("cached"), fill: true, stateKey: true},
		{name: "empty", value: []byte{}, fill: true, stateKey: true},
		{name: "negative", fill: true, stateKey: true},
		{name: "uncached", value: []byte("disk"), stateKey: true, wantLookups: 1},
		{name: "unsupported-domain", value: []byte("disk"), fill: true, wantLookups: 1},
		{name: "busy-at-capture", value: []byte("disk"), fill: true, busyBefore: true, stateKey: true, wantLookups: 1},
		{name: "busy-at-hit", value: []byte("disk"), fill: true, busyAfter: true, stateKey: true, wantLookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := disk.Close(); err != nil {
					t.Error(err)
				}
			})
			key := []byte("other-prefetch-key")
			if tc.stateKey {
				key = prefetchTestStateKey()
			}
			if tc.value != nil {
				if err := disk.Put(key, tc.value); err != nil {
					t.Fatal(err)
				}
			}
			gate := &prefetchSnapshotGate{KeyValueStore: disk, started: make(chan struct{}), release: make(chan struct{})}
			b := New(gate)
			b.SetBaseReadCacheSize(1 << 20)
			if tc.busyBefore {
				b.flushMu.Lock()
				defer b.flushMu.Unlock()
			}
			stop := errors.New("stop prefetch")
			done := make(chan error, 1)
			calls := 0
			go func() {
				done <- b.PrefetchBatch([][]byte{key}, func(i int, value []byte, present bool, err error) error {
					calls++
					if err != nil || i != 0 || present != (tc.value != nil) || !bytes.Equal(value, tc.value) {
						return fmt.Errorf("row %d = %q/%t/%v", i, value, present, err)
					}
					return stop
				})
			}()
			<-gate.started
			if tc.fill {
				_, err = b.Prefetch(key)
			}
			if tc.busyAfter {
				b.flushMu.Lock()
				defer b.flushMu.Unlock()
			}
			close(gate.release)
			if err != nil && (tc.value != nil || !b.IsKeyNotFound(err)) {
				t.Error(err)
			}
			if err := <-done; !errors.Is(err, stop) || calls != 1 || gate.lookups != tc.wantLookups {
				t.Fatalf("batch = %v, callbacks = %d, cursor views = %d (want %d)", err, calls, gate.lookups, tc.wantLookups)
			}
		})
	}
}

func TestPrefetchBatchMultiShardCoalescedAndConcurrentReaders(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := disk.Close(); err != nil {
			t.Error(err)
		}
	}()
	const totalKeys = 300
	keys := make([][]byte, 0, totalKeys)
	for i := 0; i < totalKeys; i++ {
		k := []byte(fmt.Sprintf("state-kv-batch-%04d", i))
		keys = append(keys, k)
		if i%3 != 0 {
			if err := disk.Put(k, []byte(fmt.Sprintf("val-%04d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	b := New(disk)
	b.SetBaseReadCacheSize(2 << 20)

	errCh := make(chan error, 2)
	go func() {
		errCh <- b.PrefetchBatch(keys, func(i int, value []byte, present bool, err error) error {
			if err != nil {
				return err
			}
			wantPresent := i%3 != 0
			if present != wantPresent {
				return fmt.Errorf("row %d present=%t, want %t", i, present, wantPresent)
			}
			if wantPresent && string(value) != fmt.Sprintf("val-%04d", i) {
				return fmt.Errorf("row %d value=%q", i, value)
			}
			return nil
		})
	}()
	go func() {
		for _, k := range keys {
			_, _ = b.GetNoCopyCached(k)
		}
		errCh <- nil
	}()
	for range 2 {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
	for i, k := range keys {
		got, err := b.GetNoCopyCached(k)
		if i%3 == 0 {
			if !b.IsKeyNotFound(err) {
				t.Fatalf("row %d expected ErrNotFound, got %v", i, err)
			}
		} else if err != nil || string(got) != fmt.Sprintf("val-%04d", i) {
			t.Fatalf("row %d cached mismatch: %q / %v", i, got, err)
		}
	}
}

func TestPrefetchBatchZeroPerRowClosureAllocs(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := disk.Close(); err != nil {
			t.Error(err)
		}
	}()
	const batchSize = 64
	keys := make([][]byte, batchSize)
	for i := 0; i < batchSize; i++ {
		keys[i] = []byte(fmt.Sprintf("uncached-k-%04d", i))
	}
	b := New(disk)
	b.SetBaseReadCacheSize(2 << 20)
	// First run warms pools.
	_ = b.PrefetchBatch(keys, func(int, []byte, bool, error) error { return nil })
	// Populate distinct present keys in disk so cursor.View invokes viewFn on every row.
	single := [][]byte{[]byte("single-present-key")}
	if err := disk.Put(single[0], []byte("v")); err != nil {
		t.Fatal(err)
	}
	multi := make([][]byte, batchSize)
	for i := 0; i < batchSize; i++ {
		multi[i] = []byte(fmt.Sprintf("multi-present-key-%04d", i))
		if err := disk.Put(multi[i], []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	a1 := testing.AllocsPerRun(1, func() {
		if err := b.PrefetchBatch(single, func(int, []byte, bool, error) error { return nil }); err != nil {
			t.Fatal(err)
		}
	})
	a64 := testing.AllocsPerRun(1, func() {
		if err := b.PrefetchBatch(multi, func(int, []byte, bool, error) error { return nil }); err != nil {
			t.Fatal(err)
		}
	})
	// Cache batch items + snapshot internals should remain far below 2 allocs/row (viewFn + visitErr).
	if a64-a1 > float64(batchSize)/2 {
		t.Fatalf("excessive per-row allocations in PrefetchBatch: 1-key=%.0f, 64-key=%.0f", a1, a64)
	}
}

type highQDConcurrencySnapshotter struct {
	ethdb.KeyValueStore
	openedCursors atomic.Int64
	activeViews   atomic.Int64
	maxActive     atomic.Int64
	totalViews    atomic.Int64
	closeErr      error
}

func (s *highQDConcurrencySnapshotter) NewPointReadSnapshot() (pointread.Snapshot, error) {
	inner, err := s.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
	if err != nil {
		return nil, err
	}
	return &highQDSnapshot{Snapshot: inner, parent: s}, nil
}

func (s *highQDConcurrencySnapshotter) NewPointReadSnapshotWithCapacity(cursors int) (pointread.Snapshot, error) {
	var (
		inner pointread.Snapshot
		err   error
	)
	if capSnap, ok := s.KeyValueStore.(pointread.CapacitySnapshotter); ok {
		inner, err = capSnap.NewPointReadSnapshotWithCapacity(cursors)
	} else {
		inner, err = s.KeyValueStore.(pointread.Snapshotter).NewPointReadSnapshot()
	}
	if err != nil {
		return nil, err
	}
	return &highQDSnapshot{Snapshot: inner, parent: s}, nil
}

type highQDSnapshot struct {
	pointread.Snapshot
	parent *highQDConcurrencySnapshotter
}

func (s *highQDSnapshot) NewCursor(prefix []byte) (pointread.Cursor, error) {
	c, err := s.Snapshot.NewCursor(prefix)
	if err != nil {
		return nil, err
	}
	s.parent.openedCursors.Add(1)
	return &highQDCursor{Cursor: c, parent: s.parent}, nil
}

type highQDCursor struct {
	pointread.Cursor
	parent *highQDConcurrencySnapshotter
}

func (c *highQDCursor) View(key []byte, fn func([]byte) error) (bool, error) {
	cur := c.parent.activeViews.Add(1)
	for {
		prev := c.parent.maxActive.Load()
		if cur <= prev || c.parent.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	c.parent.totalViews.Add(1)
	defer c.parent.activeViews.Add(-1)
	return c.Cursor.View(key, fn)
}

func (c *highQDCursor) Close() error {
	return errors.Join(c.Cursor.Close(), c.parent.closeErr)
}

func TestPrefetchBatchHighQDMultiWorkerPartitioningAndSafety(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()

	// Populate 256 state-shaped keys across distinct contract AccountID20 prefixes.
	const total = 256
	keys := make([][]byte, total)
	wantPresent := make([]bool, total)
	wantVals := make([][]byte, total)
	for i := 0; i < total; i++ {
		var k []byte
		k = append(k, []byte("kv3-")...)
		var acct common.AccountID
		acct[0] = byte(i * 7)
		acct[1] = byte(i >> 2)
		acct[19] = byte(i)
		k = append(k, acct[:]...)
		k = append(k, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0x00)
		var slot [32]byte
		slot[31] = byte(i)
		k = append(k, slot[:]...)
		keys[i] = k

		if i%4 != 0 {
			val := append([]byte{0x01}, bytes.Repeat([]byte{byte(i + 1)}, 32)...)
			if err := disk.Put(k, val); err != nil {
				t.Fatal(err)
			}
			wantPresent[i] = true
			wantVals[i] = val
		}
	}
	if err := disk.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}

	probe := &highQDConcurrencySnapshotter{KeyValueStore: disk}
	b := New(probe)
	b.SetBaseReadCacheSize(4 << 20)

	// Unsynchronized caller slice mutations inside visit verify under -race that
	// visit is always invoked synchronously on the caller goroutine!
	visited := make([]int, total)
	err = b.PrefetchBatch(keys, func(idx int, value []byte, present bool, err error) error {
		if err != nil {
			return err
		}
		visited[idx]++
		if present != wantPresent[idx] {
			return fmt.Errorf("key %d present=%t, want %t", idx, present, wantPresent[idx])
		}
		if present && !bytes.Equal(value, wantVals[idx]) {
			return fmt.Errorf("key %d value mismatch: got %x, want %x", idx, value, wantVals[idx])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PrefetchBatch: %v", err)
	}
	for i, c := range visited {
		if c != 1 {
			t.Fatalf("key %d visited %d times, want 1", i, c)
		}
	}
	if cursors := probe.openedCursors.Load(); cursors < 2 || cursors > 8 {
		t.Fatalf("expected 2..8 parallel worker cursors for 256 multi-prefix keys, opened %d", cursors)
	}
	if views := probe.totalViews.Load(); views != total {
		t.Fatalf("total cursor.View calls = %d, want %d", views, total)
	}

	// Verify all 256 entries (both positive and negative) are now warm in baseReadCache!
	for i, k := range keys {
		got, err := b.GetNoCopyCached(k)
		if !wantPresent[i] {
			if !b.IsKeyNotFound(err) {
				t.Fatalf("absent key %d expected not-found, got %v", i, err)
			}
		} else if err != nil || !bytes.Equal(got, wantVals[i]) {
			t.Fatalf("cached key %d = (%x, %v), want %x", i, got, err, wantVals[i])
		}
	}

	// Verify early visit stop and cursor Close error propagation on >= 32 parallel batch!
	b2 := New(probe)
	b2.SetBaseReadCacheSize(4 << 20)
	stopErr := errors.New("early caller stop")
	visitCalls := 0
	err = b2.PrefetchBatch(keys[:64], func(int, []byte, bool, error) error {
		visitCalls++
		return stopErr
	})
	if !errors.Is(err, stopErr) || visitCalls != 1 {
		t.Fatalf("parallel early stop = (%v, calls=%d), want (stopErr, 1)", err, visitCalls)
	}

	wantCloseErr := errors.New("cursor close fault")
	probeErr := &highQDConcurrencySnapshotter{KeyValueStore: disk, closeErr: wantCloseErr}
	b3 := New(probeErr)
	b3.SetBaseReadCacheSize(4 << 20)
	if err := b3.PrefetchBatch(keys[:64], func(int, []byte, bool, error) error { return nil }); !errors.Is(err, wantCloseErr) {
		t.Fatalf("parallel cursor close error not joined: got %v, want %v", err, wantCloseErr)
	}
}

func TestPrefetchBatchGlobalHelperSemaphoreBoundsConcurrentFanOut(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()

	const (
		callers       = 16
		keysPerCaller = 128
		totalKeys     = callers * keysPerCaller
	)
	callerKeys := make([][][]byte, callers)
	callerVals := make([][][]byte, callers)
	batch := disk.NewBatch()
	for c := 0; c < callers; c++ {
		callerKeys[c] = make([][]byte, keysPerCaller)
		callerVals[c] = make([][]byte, keysPerCaller)
		for i := 0; i < keysPerCaller; i++ {
			idx := c*keysPerCaller + i
			var k []byte
			k = append(k, []byte("kv3-")...)
			var acct common.AccountID
			acct[0] = byte((i * 13) ^ c)
			acct[1] = byte(idx >> 4)
			acct[19] = byte(idx)
			k = append(k, acct[:]...)
			k = append(k, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0x00)
			var slot [32]byte
			slot[30] = byte(c)
			slot[31] = byte(i)
			k = append(k, slot[:]...)
			callerKeys[c][i] = k

			val := append([]byte{0x01}, bytes.Repeat([]byte{byte((idx % 251) + 1)}, 32)...)
			callerVals[c][i] = val
			if err := batch.Put(k, val); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	batch.Reset()
	if err := disk.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}

	probe := &highQDConcurrencySnapshotter{KeyValueStore: disk}
	b := New(probe)
	b.SetBaseReadCacheSize(8 << 20)

	overflowBefore := prefetchOverflowGoroutines.Load()
	startCh := make(chan struct{})
	errCh := make(chan error, callers)
	var wg sync.WaitGroup
	for c := 0; c < callers; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			<-startCh
			seen := make([]int, keysPerCaller)
			err := b.PrefetchBatch(callerKeys[cid], func(idx int, value []byte, present bool, rErr error) error {
				if rErr != nil {
					return rErr
				}
				seen[idx]++
				if !present || !bytes.Equal(value, callerVals[cid][idx]) {
					return fmt.Errorf("caller %d key %d mismatch: present=%t got=%x want=%x", cid, idx, present, value, callerVals[cid][idx])
				}
				return nil
			})
			if err != nil {
				errCh <- err
				return
			}
			for i, cnt := range seen {
				if cnt != 1 {
					errCh <- fmt.Errorf("caller %d key %d visited %d times, want 1", cid, i, cnt)
					return
				}
			}
		}(c)
	}
	close(startCh)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	if got := prefetchOverflowGoroutines.Load() - overflowBefore; got != 0 {
		t.Fatalf("unexpected overflow prefetch goroutines spawned: %d, want 0", got)
	}
	if maxActive := probe.maxActive.Load(); maxActive > callers+prefetchMaxWorkers {
		t.Fatalf("peak concurrent cursor views = %d > callers(%d)+prefetchMaxWorkers(%d)", maxActive, callers, prefetchMaxWorkers)
	}
	if views := probe.totalViews.Load(); views != totalKeys {
		t.Fatalf("total cursor views = %d, want %d", views, totalKeys)
	}
	if held := len(prefetchHelperSem); held != 0 {
		t.Fatalf("prefetchHelperSem leaked %d tokens after concurrent batches", held)
	}
}

func BenchmarkPrefetchBatchHighQDMultiPrefixPebble(b *testing.B) {
	// Small 1 MiB Pebble block cache over ~20 MiB of multi-SST Zstd-compressed
	// rows so misses exercise real SST pread + Zstd decompression across cursors.
	disk, err := rawdb.NewPebbleDB(b.TempDir(), 1, 32)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = disk.Close() }()

	const rows = 16384
	keys := make([][]byte, rows)
	valBuf := make([]byte, 1281)
	valBuf[0] = 0x01
	batch := disk.NewBatch()
	for i := 0; i < rows; i++ {
		var k []byte
		k = append(k, []byte("kv3-")...)
		var acct common.AccountID
		acct[0] = byte(i >> 6)
		acct[1] = byte(i)
		acct[19] = byte(i * 13)
		k = append(k, acct[:]...)
		k = append(k, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0x00)
		var slot [32]byte
		slot[0] = byte(i >> 4)
		slot[31] = byte(i)
		k = append(k, slot[:]...)
		keys[i] = k
		// Semi-random pseudo-entropy so Zstd still compresses realistic payloads
		// while forcing genuine per-block decompression work on cache miss.
		for j := 1; j < len(valBuf); j += 8 {
			x := uint64(i*2654435761) ^ uint64(j*2246822519)
			valBuf[j] = byte(x)
			valBuf[j+1] = byte(x >> 8)
			valBuf[j+2] = byte(x >> 16)
			valBuf[j+3] = byte(x >> 24)
		}
		if err := batch.Put(k, valBuf); err != nil {
			b.Fatal(err)
		}
		if batch.ValueSize() >= 4<<20 {
			if err := batch.Write(); err != nil {
				b.Fatal(err)
			}
			batch.Reset()
		}
	}
	if batch.ValueSize() > 0 {
		if err := batch.Write(); err != nil {
			b.Fatal(err)
		}
	}
	if err := disk.Compact(nil, nil); err != nil {
		b.Fatal(err)
	}

	for _, batchSize := range []int{64, 256} {
		for _, maxWorkers := range []int{1, 8} {
			mode := "single_cursor_qd1"
			if maxWorkers > 1 {
				mode = "multi_worker_qd8"
			}
			b.Run(fmt.Sprintf("keys=%d/%s", batchSize, mode), func(b *testing.B) {
				buf := New(disk)
				reqs := make([][]byte, batchSize)
				b.ReportAllocs()
				for n := 0; n < b.N; n++ {
					b.StopTimer()
					buf.SetBaseReadCacheSize(4 << 20)
					for j := range reqs {
						reqs[j] = keys[(n*batchSize+j*1031)&(rows-1)]
					}
					b.StartTimer()
					err = buf.prefetchBatchWithWorkers(reqs, maxWorkers, func(_ int, _ []byte, present bool, err error) error {
						if !present && err == nil {
							return errors.New("unexpected missing key")
						}
						return err
					})
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
