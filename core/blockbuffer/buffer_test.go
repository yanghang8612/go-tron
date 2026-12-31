package blockbuffer

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// blockingWriter is an ethdb.KeyValueWriter whose first Put blocks until a
// release channel is closed, simulating slow disk I/O mid-flush. Used to
// hold FlushUpTo inside its critical section deterministically.
type blockingWriter struct {
	started chan struct{} // closed when the first Put is entered
	release chan struct{} // Put returns once this is closed
	once    sync.Once
	puts    atomic.Int32
}

type stringKeyWriterProbe struct {
	putKeys       []string
	deleteKeys    []string
	ops           []string
	genericWrites int
}

type pointReadFailureReader struct {
	ethdb.KeyValueReader
	err error
}

func (r pointReadFailureReader) Get([]byte) ([]byte, error) {
	return nil, r.err
}

func TestLayerShardFitsOneCacheLine(t *testing.T) {
	if size := unsafe.Sizeof(layerShard{}); size != 64 {
		t.Fatalf("layerShard size = %d, want 64", size)
	}
}

func TestReadSnapshotPinsBaseAndLayerTopologyAcrossFlush(t *testing.T) {
	base, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if err := base.Put([]byte("state/base"), []byte("base-before")); err != nil {
		t.Fatal(err)
	}

	buf := New(base)
	buf.BeginBlock(bufHash(1), 1)
	if err := buf.Put([]byte("state/overlay"), []byte("overlay-before")); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	snapshot, err := buf.NewReadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()

	if err := base.Put([]byte("state/base"), []byte("base-after")); err != nil {
		t.Fatal(err)
	}
	buf.BeginBlock(bufHash(2), 2)
	if err := buf.Put([]byte("state/overlay"), []byte("overlay-after")); err != nil {
		t.Fatal(err)
	}
	if err := buf.Put([]byte("state/future"), []byte("future")); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.FlushUpTo(1, base); err != nil {
		t.Fatal(err)
	}

	for key, want := range map[string]string{
		"state/base":    "base-before",
		"state/overlay": "overlay-before",
	} {
		got, err := snapshot.Get([]byte(key))
		if err != nil || string(got) != want {
			t.Fatalf("snapshot.Get(%q) = (%q,%v), want %q", key, got, err, want)
		}
	}
	if ok, err := snapshot.Has([]byte("state/future")); err != nil || ok {
		t.Fatalf("snapshot future key = (%v,%v), want false/nil", ok, err)
	}

	it := snapshot.NewIterator([]byte("state/"), nil)
	defer it.Release()
	got := make(map[string]string)
	for it.Next() {
		got[string(it.Key())] = string(it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, map[string]string{
		"state/base":    "base-before",
		"state/overlay": "overlay-before",
	}) {
		t.Fatalf("snapshot iterator = %v", got)
	}
	key, value, ok, err := snapshot.SeekPrefix([]byte("state/"), nil)
	if err != nil || !ok || string(key) != "state/base" || string(value) != "base-before" {
		t.Fatalf("snapshot seek = (%q,%q,%v,%v), want state/base/base-before/true/nil", key, value, ok, err)
	}
}

func TestReadSnapshotDurablePrefixSeekBypassesOverlay(t *testing.T) {
	base, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if err := base.Put([]byte("idx/0002"), []byte("durable")); err != nil {
		t.Fatal(err)
	}

	buf := New(base)
	buf.BeginBlock(bufHash(1), 1)
	if err := buf.Put([]byte("idx/0001"), []byte("overlay")); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	snapshot, err := buf.NewReadSnapshotThrough(1)
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()

	key, value, ok, err := snapshot.SeekPrefix([]byte("idx/"), nil)
	if err != nil || !ok || string(key) != "idx/0001" || string(value) != "overlay" {
		t.Fatalf("logical seek = (%q,%q,%v,%v), want overlay row", key, value, ok, err)
	}
	key, value, ok, err = snapshot.SeekDurablePrefix([]byte("idx/"), nil)
	if err != nil || !ok || string(key) != "idx/0002" || string(value) != "durable" {
		t.Fatalf("durable seek = (%q,%q,%v,%v), want durable row", key, value, ok, err)
	}
}

func TestReadSnapshotThroughExcludesFutureLayers(t *testing.T) {
	base, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	buf := New(base)
	buf.BeginBlock(bufHash(1), 1)
	if err := buf.Put([]byte("state/value"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	buf.BeginBlock(bufHash(2), 2)
	if err := buf.Put([]byte("state/value"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := buf.Put([]byte("state/future"), []byte("future")); err != nil {
		t.Fatal(err)
	}

	assertBlockOne := func(snapshot *ReadSnapshot) {
		t.Helper()
		defer snapshot.Close()
		got, err := snapshot.Get([]byte("state/value"))
		if err != nil || string(got) != "one" {
			t.Fatalf("bounded value = (%q,%v), want one", got, err)
		}
		if ok, err := snapshot.Has([]byte("state/future")); err != nil || ok {
			t.Fatalf("bounded future key = (%v,%v), want false/nil", ok, err)
		}
	}

	snapshot, err := buf.NewReadSnapshotThrough(1)
	if err != nil {
		t.Fatal(err)
	}
	assertBlockOne(snapshot)

	// The boundary remains effective after the future layer is promoted.
	buf.CommitBlock()
	snapshot, err = buf.NewReadSnapshotThrough(1)
	if err != nil {
		t.Fatal(err)
	}
	assertBlockOne(snapshot)

	latest, err := buf.NewReadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer latest.Close()
	if got, err := latest.Get([]byte("state/value")); err != nil || string(got) != "two" {
		t.Fatalf("latest value = (%q,%v), want two", got, err)
	}
}

func pendingOwnedPuts(l *layer) int {
	total := 0
	for i := range l.shards {
		s := &l.shards[i]
		s.mu.RLock()
		total += int(s.pendingOwnedPuts)
		s.mu.RUnlock()
	}
	return total
}

func (w *stringKeyWriterProbe) Put([]byte, []byte) error {
	w.genericWrites++
	return nil
}

func (w *stringKeyWriterProbe) Delete([]byte) error {
	w.genericWrites++
	return nil
}

func (w *stringKeyWriterProbe) PutString(key string, _ []byte) error {
	w.putKeys = append(w.putKeys, key)
	w.ops = append(w.ops, "put:"+key)
	return nil
}

func (w *stringKeyWriterProbe) DeleteString(key string) error {
	w.deleteKeys = append(w.deleteKeys, key)
	w.ops = append(w.ops, "del:"+key)
	return nil
}

func TestWriteLayerSortedOrdersPhysicalKeys(t *testing.T) {
	buf := New(nil)
	layer := newLayer(bufHash(1), 1)
	buf.putIntoString(layer, "z-key", []byte("z"))
	buf.deleteIntoString(layer, "m-key")
	buf.putIntoString(layer, "a-key", []byte("a"))
	probe := new(stringKeyWriterProbe)
	if err := writeLayerSorted(layer, probe); err != nil {
		t.Fatal(err)
	}
	want := []string{"put:a-key", "del:m-key", "put:z-key"}
	if !slices.Equal(probe.ops, want) {
		t.Fatalf("ordered operations = %q, want %q", probe.ops, want)
	}
}

func TestWriteMergedLayerOpsSortedOrdersPhysicalKeys(t *testing.T) {
	ops := map[string]mergedLayerOp{
		"z-key": {value: []byte("z")},
		"m-key": {delete: true},
		"a-key": {value: []byte("a")},
	}
	probe := new(stringKeyWriterProbe)
	if err := writeMergedLayerOpsSorted(ops, probe); err != nil {
		t.Fatal(err)
	}
	want := []string{"put:a-key", "del:m-key", "put:z-key"}
	if !slices.Equal(probe.ops, want) {
		t.Fatalf("ordered operations = %q, want %q", probe.ops, want)
	}
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func TestWriteLayerUsesStringKeyWriter(t *testing.T) {
	buf := New(nil)
	layer := newLayer(bufHash(1), 1)
	buf.putIntoString(layer, "put-key", []byte("value"))
	buf.deleteIntoString(layer, "delete-key")
	probe := new(stringKeyWriterProbe)
	if err := writeLayer(layer, probe); err != nil {
		t.Fatal(err)
	}
	if probe.genericWrites != 0 {
		t.Fatalf("generic []byte writes = %d, want 0", probe.genericWrites)
	}
	if len(probe.putKeys) != 1 || probe.putKeys[0] != "put-key" {
		t.Fatalf("string put keys = %q, want [put-key]", probe.putKeys)
	}
	if len(probe.deleteKeys) != 1 || probe.deleteKeys[0] != "delete-key" {
		t.Fatalf("string delete keys = %q, want [delete-key]", probe.deleteKeys)
	}
}

func (w *blockingWriter) Put(key, value []byte) error {
	w.puts.Add(1)
	w.once.Do(func() {
		close(w.started)
		<-w.release
	})
	return nil
}

func (w *blockingWriter) Delete(key []byte) error { return nil }

type countingBatcher struct {
	ethdb.KeyValueStore
	batches  atomic.Int32
	writes   atomic.Int32
	ops      atomic.Int32
	sizeHint atomic.Int64
}

func (w *countingBatcher) NewBatch() ethdb.Batch {
	w.batches.Add(1)
	return &countingBatch{
		Batch:  w.KeyValueStore.NewBatch(),
		writes: &w.writes,
		ops:    &w.ops,
	}
}

func (w *countingBatcher) NewBatchWithSize(size int) ethdb.Batch {
	w.batches.Add(1)
	w.sizeHint.Store(int64(size))
	return &countingBatch{
		Batch:  w.KeyValueStore.NewBatchWithSize(size),
		writes: &w.writes,
		ops:    &w.ops,
	}
}

type countingBatch struct {
	ethdb.Batch
	writes *atomic.Int32
	ops    *atomic.Int32
}

func (b *countingBatch) Put(key, value []byte) error {
	b.ops.Add(1)
	return b.Batch.Put(key, value)
}

func (b *countingBatch) Delete(key []byte) error {
	b.ops.Add(1)
	return b.Batch.Delete(key)
}

func (b *countingBatch) Write() error {
	b.writes.Add(1)
	return b.Batch.Write()
}

var errForcedBatchWrite = errors.New("forced batch write failure")

type failingBatcher struct {
	ethdb.KeyValueStore
}

func (w *failingBatcher) NewBatch() ethdb.Batch {
	return &failingBatch{Batch: w.KeyValueStore.NewBatch()}
}

func (w *failingBatcher) NewBatchWithSize(size int) ethdb.Batch {
	return &failingBatch{Batch: w.KeyValueStore.NewBatchWithSize(size)}
}

type failingBatch struct {
	ethdb.Batch
}

func (b *failingBatch) Write() error {
	return errForcedBatchWrite
}

func bufHash(b byte) common.Hash {
	var h common.Hash
	h[31] = b
	return h
}

func mustGet(t *testing.T, b *Buffer, key []byte, want []byte) {
	t.Helper()
	got, err := b.Get(key)
	if err != nil {
		t.Fatalf("Get(%q) err: %v", key, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("Get(%q) = %q, want %q", key, got, want)
	}
}

func mustNotFound(t *testing.T, b *Buffer, key []byte) {
	t.Helper()
	_, err := b.Get(key)
	if err == nil {
		t.Fatalf("Get(%q) expected error, got nil", key)
	}
	has, _ := b.Has(key)
	if has {
		t.Fatalf("Has(%q) = true, want false", key)
	}
}

// Read-through: keys not in any layer fall through to base.
func TestBuffer_ReadThroughToBase(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	if err := base.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	b := New(base)
	mustGet(t, b, []byte("k1"), []byte("v1"))
}

// Writes in active layer are immediately visible to Get/Has.
func TestBuffer_WriteThenReadInActiveLayer(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	if err := b.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, b, []byte("k"), []byte("v"))
	has, _ := b.Has([]byte("k"))
	if !has {
		t.Fatal("Has() = false, want true")
	}
}

func TestBufferBatchWritesActiveLayer(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)

	batch := b.NewBatch()
	if err := batch.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Get([]byte("k1")); err == nil {
		t.Fatal("batch write became visible before Write")
	}
	if err := batch.Delete([]byte("k1")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Put([]byte("k1"), []byte("v3")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, b, []byte("k1"), []byte("v3"))
	mustGet(t, b, []byte("k2"), []byte("v2"))

	batch.Reset()
	if err := batch.Delete([]byte("k2")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	mustNotFound(t, b, []byte("k2"))
}

func TestBufferBatchOwnsValuesAfterWrite(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)

	value := []byte("original")
	batch := b.NewBatch()
	if err := batch.Put([]byte("key"), value); err != nil {
		t.Fatal(err)
	}
	copy(value, "mutated!")
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	batch.Reset()
	batch.Close()

	mustGet(t, b, []byte("key"), []byte("original"))
}

func TestBufferBatchOwnsKeysBeforeWrite(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)

	key := []byte("original-key")
	batch := b.NewBatch()
	if err := batch.Put(key, []byte("value")); err != nil {
		t.Fatal(err)
	}
	copy(key, "mutated-key!")
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, b, []byte("original-key"), []byte("value"))
	mustNotFound(t, b, []byte("mutated-key!"))
}

func TestBufferBatchPutOwnedValueRetainsValueAndOwnsKey(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	key := []byte("owned-value-key")
	value := []byte("owned-value")
	batch := b.NewBatch()
	owned := batch.(interface {
		PutOwnedValue(key, value []byte) error
	})
	if err := owned.PutOwnedValue(key, value); err != nil {
		t.Fatal(err)
	}
	key[0] = 'X'
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	got, err := b.GetNoCopy([]byte("owned-value-key"))
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("owned value read = (%q,%v)", got, err)
	}
	if &got[0] != &value[0] {
		t.Fatal("PutOwnedValue copied the transferred value")
	}
	mustNotFound(t, b, []byte("Xwned-value-key"))
}

func TestBufferBatchPutOwnedKeyValueRetainsBothInputs(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	keyArena := []byte("prefix-owned-key-suffix")
	key := keyArena[len("prefix-"):len("prefix-owned-key"):len("prefix-owned-key")]
	value := []byte("owned-value")
	batch := b.NewBatch().(*bufferBatch)
	if err := batch.PutOwnedKeyValue(key, value); err != nil {
		t.Fatal(err)
	}
	if unsafe.StringData(batch.ops[0].key) != unsafe.SliceData(key) {
		t.Fatal("PutOwnedKeyValue copied the transferred key")
	}
	if got := pendingOwnedPuts(b.inflight[0]); got != 1 {
		t.Fatalf("pending owned puts = %d, want 1", got)
	}
	// The string alias, rather than a live caller slice, must keep the arena
	// reachable until the batch publishes the operation.
	keyArena = nil
	key = nil
	runtime.GC()
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	if got := pendingOwnedPuts(b.inflight[0]); got != 0 {
		t.Fatalf("pending owned puts after Write = %d, want 0", got)
	}
	// Write leaves operations available until Reset, but their reservation was
	// already consumed and must not be decremented twice.
	batch.Reset()
	got, err := b.GetNoCopy([]byte("owned-key"))
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("owned key/value read = (%q,%v)", got, err)
	}
	if &got[0] != &value[0] {
		t.Fatal("PutOwnedKeyValue copied the transferred value")
	}
}

func TestBufferBatchIdenticalDelayedMutations(t *testing.T) {
	t.Run("prefix_snapshot", func(t *testing.T) {
		checkBufferBatchIdenticalDelayedMutations(t, false)
	})
	t.Run("materialized_without_snapshot", func(t *testing.T) {
		checkBufferBatchIdenticalDelayedMutations(t, true)
	})
}

func checkBufferBatchIdenticalDelayedMutations(t *testing.T, materialized bool) {
	t.Helper()
	const prefix = "delayed/"
	key, tomb := []byte(prefix+"key"), []byte(prefix+"tomb")
	original := []byte("value")
	b := New(nil)
	b.BeginBlock(bufHash(1), 1)
	// Seed via an ordinary batch so the shards start nonempty but unmarked.
	seed := b.NewBatch().(*bufferBatch)
	if err := seed.PutOwnedValue(key, original); err != nil {
		t.Fatal(err)
	}
	if err := seed.Delete(tomb); err != nil {
		t.Fatal(err)
	}
	if err := seed.Write(); err != nil {
		t.Fatal(err)
	}
	put, del := b.NewBatch().(*bufferBatch), b.NewBatch()
	if err := put.PutOwnedKeyValue(key, bytes.Clone(original)); err != nil {
		t.Fatal(err)
	}
	if err := del.Delete(tomb); err != nil {
		t.Fatal(err)
	}
	if materialized {
		if err := b.ApplyMutationBatch(2, len(key)+len(tomb), len(original), func(i int) ([]byte, []byte, bool) {
			if i == 0 {
				return key, original, false
			}
			return tomb, nil, true
		}); err != nil {
			t.Fatal(err)
		}
	}
	b.CommitBlock()
	l := b.layers[0]
	for _, k := range [][]byte{key, tomb} {
		if l.shardForBytes(k).hasFlag(layerShardFlagMaterialized) != materialized {
			t.Fatalf("wrong materialization flag for %q", k)
		}
	}
	var snap *layerPrefixBucketSnapshot
	if materialized {
		// ApplyMutationBatch copies the value into its own arena.
		stored, found, deleted := l.lookup(key)
		if !found || deleted || !bytes.Equal(stored, original) || l.prefixSnap.Load() != nil {
			t.Fatal("expected materialized value without a prefix snapshot")
		}
		original = stored
	} else {
		var ok bool
		snap, ok = l.ensurePrefixBucketSnapshot(prefix)
		if !ok || len(snap.entries) != 2 || !snap.entries[1].deleted {
			t.Fatal("missing original value or tombstone in snapshot")
		}
	}
	if err := del.Write(); err != nil {
		t.Fatal(err)
	}
	if l.prefixSnap.Load() != snap || pendingOwnedPuts(l) != 1 {
		t.Fatal("repeated delete invalidated the snapshot or altered a pending reservation")
	}
	if err := put.Write(); err != nil {
		t.Fatal(err)
	}
	if l.prefixSnap.Load() != snap || pendingOwnedPuts(l) != 0 || put.ops[0].reservedOwnedPut {
		t.Fatal("repeated put invalidated the snapshot or left a pending reservation")
	}

	// Readers can continue using the same value and immutable snapshot while
	// the two operations are replayed against their captured committed layer.
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 64 {
			v, found, deleted := l.lookup(key)
			if !found || deleted || unsafe.SliceData(v) != unsafe.SliceData(original) || l.prefixSnap.Load() != snap {
				t.Error("repeated put replaced the original value or snapshot")
				return
			}
			if _, found, deleted := l.lookup(tomb); found || !deleted {
				t.Error("repeated delete lost the tombstone")
				return
			}
		}
	})
	for range 64 {
		if err := put.Write(); err != nil {
			t.Error(err)
			break
		}
		if err := del.Write(); err != nil {
			t.Error(err)
			break
		}
	}
	wg.Wait()
}

func TestBufferBatchDelayedMutationMustInvalidate(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after []byte
		withRange     bool
		del           bool
	}{
		{name: "nil-to-empty", after: []byte{}},
		{name: "empty-to-nil", before: []byte{}},
		{name: "put-with-range", before: []byte("same"), after: []byte("same"), withRange: true},
		{name: "delete-with-range", del: true, withRange: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := New(nil)
			b.BeginBlock(bufHash(1), 1)
			if tc.withRange {
				if err := b.DeleteRange([]byte("a"), []byte("b")); err != nil {
					t.Fatal(err)
				}
			}
			key := []byte("delayed/key")
			batch := b.NewBatch().(*bufferBatch)
			if tc.del {
				if err := b.Delete(key); err != nil {
					t.Fatal(err)
				}
				if err := batch.Delete(key); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := b.PutOwnedValue(key, tc.before); err != nil {
					t.Fatal(err)
				}
				if err := batch.PutOwnedKeyValue(key, tc.after); err != nil {
					t.Fatal(err)
				}
			}
			b.CommitBlock()
			l := b.layers[0]
			if _, ok := l.ensurePrefixBucketSnapshot("delayed/"); !ok {
				t.Fatal("could not publish snapshot")
			}
			if err := batch.Write(); err != nil {
				t.Fatal(err)
			}
			if l.prefixSnap.Load() != nil || pendingOwnedPuts(l) != 0 {
				t.Fatal("delayed mutation left a stale snapshot or reservation")
			}
			v, found, deleted := l.lookup(key)
			if deleted != tc.del || found == tc.del || (v == nil) != (tc.after == nil) || !bytes.Equal(v, tc.after) {
				t.Fatalf("delayed mutation: value=%#v found=%v deleted=%v", v, found, deleted)
			}
		})
	}
}

func TestBufferBatchResetReleasesOwnedInputs(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	batch := b.NewBatch().(*bufferBatch)
	if err := batch.PutOwnedKeyValue([]byte("owned-key"), []byte("owned-value")); err != nil {
		t.Fatal(err)
	}
	if got := pendingOwnedPuts(b.inflight[0]); got != 1 {
		t.Fatalf("pending owned puts = %d, want 1", got)
	}
	batch.Reset()
	if got := pendingOwnedPuts(b.inflight[0]); got != 0 {
		t.Fatalf("pending owned puts after Reset = %d, want 0", got)
	}
	if len(batch.ops) != 0 || batch.size != 0 {
		t.Fatalf("Reset left len/size = %d/%d", len(batch.ops), batch.size)
	}
	if retained := batch.ops[:cap(batch.ops)][0]; retained.key != "" || retained.value != nil || retained.target != nil {
		t.Fatalf("Reset retained operation references: %+v", retained)
	}
}

func TestBufferAndLayerViewPutOwnedValueRetainValueAndOwnKey(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	h, ok := b.NewestInflight()
	if !ok {
		t.Fatal("missing in-flight layer")
	}
	writers := map[string]interface {
		PutOwnedValue(key, value []byte) error
	}{
		"buffer":     b,
		"layer-view": b.ViewLayer(h),
	}
	for name, writer := range writers {
		t.Run(name, func(t *testing.T) {
			key := []byte(name + "-owned-key")
			wantKey := append([]byte(nil), key...)
			value := []byte(name + "-owned-value")
			if err := writer.PutOwnedValue(key, value); err != nil {
				t.Fatal(err)
			}
			key[0] = 'X'
			got, err := b.GetNoCopy(wantKey)
			if err != nil || !bytes.Equal(got, value) {
				t.Fatalf("owned value read = (%q,%v), want %q", got, err, value)
			}
			if &got[0] != &value[0] {
				t.Fatal("PutOwnedValue copied the transferred value")
			}
			mustNotFound(t, b, key)
		})
	}
}

func TestBufferLayerAndBatchPutStringOwnedValueRetainInputs(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	h, ok := b.NewestInflight()
	if !ok {
		t.Fatal("missing in-flight layer")
	}
	writers := map[string]interface {
		PutStringOwnedValue(key string, value []byte) error
	}{
		"buffer":     b,
		"layer-view": b.ViewLayer(h),
	}
	for name, writer := range writers {
		key := name + "-string-owned-key"
		value := []byte(name + "-string-owned-value")
		if err := writer.PutStringOwnedValue(key, value); err != nil {
			t.Fatal(err)
		}
		got, err := b.GetNoCopy([]byte(key))
		if err != nil || !bytes.Equal(got, value) {
			t.Fatalf("%s read = (%q,%v), want %q", name, got, err, value)
		}
		if &got[0] != &value[0] {
			t.Fatalf("%s copied the transferred value", name)
		}
	}

	batch := b.NewBatch().(*bufferBatch)
	key := "batch-string-owned-key"
	value := []byte("batch-string-owned-value")
	if err := batch.PutStringOwnedValue(key, value); err != nil {
		t.Fatal(err)
	}
	if unsafe.StringData(batch.ops[0].key) != unsafe.StringData(key) {
		t.Fatal("batch copied the immutable string key")
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	got, err := b.GetNoCopy([]byte(key))
	if err != nil || !bytes.Equal(got, value) || &got[0] != &value[0] {
		t.Fatalf("batch read = (%q,%v), want retained %q", got, err, value)
	}
}

func TestStructuredStateKVLatestOwnedWritersRetainValueAndOwnKey(t *testing.T) {
	type writer interface {
		PutStateKVLatestOwnedValue(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey, value []byte) error
	}
	tests := []struct {
		name  string
		write func(t *testing.T, b *Buffer, w writer)
	}{
		{name: "buffer", write: func(t *testing.T, _ *Buffer, w writer) {}},
		{name: "layer-view", write: func(t *testing.T, _ *Buffer, w writer) {}},
		{name: "batch", write: func(t *testing.T, _ *Buffer, w writer) {
			if err := w.(ethdb.Batch).Write(); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := New(rawdb.NewMemoryDatabase())
			b.BeginBlock(bufHash(1), 1)
			h, _ := b.NewestInflight()
			var w writer
			switch tc.name {
			case "buffer":
				w = b
			case "layer-view":
				w = b.ViewLayer(h)
			case "batch":
				w = b.NewBatch().(writer)
			}
			prefix := []byte("state-prefix-")
			var accountID common.AccountID
			accountID[0] = 0x7a
			logicalKey := []byte("owned-logical-key")
			wantKey := []byte(joinStateKVLatestKey(prefix, accountID, 17, 3, logicalKey))
			value := []byte("owned-encoded-value")
			if err := w.PutStateKVLatestOwnedValue(prefix, accountID, 17, 3, logicalKey, value); err != nil {
				t.Fatal(err)
			}
			logicalKey[0] = 'X'
			tc.write(t, b, w)
			got, err := b.GetNoCopy(wantKey)
			if err != nil || !bytes.Equal(got, value) {
				t.Fatalf("owned structured value read = (%q,%v)", got, err)
			}
			if &got[0] != &value[0] {
				t.Fatal("structured owned writer copied value")
			}
		})
	}
}

func BenchmarkBufferBatchWrite(b *testing.B) {
	benchmarkBufferBatchWrite(b, false)
}

func BenchmarkBufferBatchWriteOwnedValues(b *testing.B) {
	benchmarkBufferBatchWrite(b, true)
}

// BenchmarkBufferBatchWriteCommittedPendingLayers models the range-owned
// latest-state batch at mainnet's usual unsolidified depth. Every operation is
// captured against the newest of 20 committed layers, so the benchmark covers
// both stale-target validation and committed-target classification before the
// writes are published into the layer shards.
func BenchmarkBufferBatchWriteCommittedPendingLayers(b *testing.B) {
	const (
		layers = 20
		ops    = 4096
	)
	keys := make([]string, ops)
	for i := range keys {
		keys[i] = fmt.Sprintf("state-kv-latest-v2-benchmark-%08d", i)
	}
	value := []byte("encoded-latest-value")
	b.ReportAllocs()
	b.SetBytes(int64(ops * (len(keys[0]) + len(value))))
	b.ResetTimer()
	for b.Loop() {
		b.StopTimer()
		buffer := New(rawdb.NewMemoryDatabase())
		for number := 1; number <= layers; number++ {
			buffer.BeginBlock(bufHash(byte(number)), uint64(number))
			buffer.CommitBlock()
		}
		target := buffer.layers[len(buffer.layers)-1]
		batch := &bufferBatch{
			parent: buffer,
			ops:    make([]bufferBatchOp, ops),
		}
		var shardCounts [layerShardCount]int
		for i, key := range keys {
			batch.ops[i] = bufferBatchOp{key: key, value: value, target: target}
			shardCounts[layerShardIndexString(key)]++
		}
		for shard, count := range shardCounts {
			if count != 0 {
				target.shards[shard].writes = make(map[string][]byte, count)
			}
		}
		b.StartTimer()
		remaining, err := batch.WriteCommitted(false)
		if err != nil || remaining != 0 {
			b.Fatalf("WriteCommitted = remaining %d err %v", remaining, err)
		}
	}
}

func benchmarkBufferBatchWrite(b *testing.B, ownedValues bool) {
	buffer := New(rawdb.NewMemoryDatabase())
	buffer.BeginBlock(bufHash(1), 1)
	keys := make([][]byte, 128)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("batch-key-%03d", i))
	}
	value := bytes.Repeat([]byte{0xab}, 1024)
	b.ReportAllocs()
	b.SetBytes(int64(len(keys) * len(value)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := buffer.NewBatchWithSize(len(keys) * (len(value) + 16))
		owned, _ := batch.(interface {
			PutOwnedValue(key, value []byte) error
		})
		for _, key := range keys {
			var err error
			if ownedValues {
				err = owned.PutOwnedValue(key, value)
			} else {
				err = batch.Put(key, value)
			}
			if err != nil {
				b.Fatal(err)
			}
		}
		if err := batch.Write(); err != nil {
			b.Fatal(err)
		}
		batch.Close()
	}
}

func BenchmarkPebbleFlushBatchSizing(b *testing.B) {
	db, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })

	puts := newLayer(bufHash(1), 1)
	value := bytes.Repeat([]byte{0xcd}, 1024)
	setup := &Buffer{}
	for i := 0; i < 2048; i++ {
		setup.putIntoString(puts, fmt.Sprintf("flush-key-%04d", i), value)
	}
	deletes := newLayer(bufHash(2), 2)
	for i := 0; i < 32768; i++ {
		setup.deleteIntoString(deletes, fmt.Sprintf("deleted-state-key-%08d", i))
	}

	for _, workload := range []struct {
		name  string
		layer *layer
	}{
		{name: "puts", layer: puts},
		{name: "deletes", layer: deletes},
	} {
		b.Run(workload.name, func(b *testing.B) {
			_, encodedSize, _ := layerWriteStats(workload.layer)
			exactSize := pebbleBatchHeaderSize + encodedSize
			for _, sizing := range []struct {
				name string
				size int
			}{
				{name: "unsized"},
				{name: "exact-final-size", size: exactSize},
				{name: "with-record-slack", size: exactSize + pebbleBatchRecordSlack},
			} {
				b.Run(sizing.name, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						var batch ethdb.Batch
						if sizing.size == 0 {
							batch = db.NewBatch()
						} else {
							batch = db.NewBatchWithSize(sizing.size)
						}
						if err := writeLayer(workload.layer, batch); err != nil {
							b.Fatal(err)
						}
						closeBatch(batch)
					}
				})
			}
		})
	}
}

func BenchmarkPebbleFlushKeyOrder(b *testing.B) {
	const keyCount = 60000
	layer := newLayer(bufHash(1), 1)
	owner := new(Buffer)
	value := bytes.Repeat([]byte{0xcd}, 32)
	for i := 0; i < keyCount; i++ {
		owner.putIntoString(layer, fmt.Sprintf("state-%08x-%08x", i*2654435761, i), value)
	}
	_, encodedSize, _ := layerWriteStats(layer)

	for _, ordered := range []bool{false, true} {
		name := "map-order"
		if ordered {
			name = "sorted"
		}
		b.Run(name, func(b *testing.B) {
			db, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { db.Close() })
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				batch := db.NewBatchWithSize(pebbleBatchHeaderSize + encodedSize + pebbleBatchRecordSlack)
				if !ordered {
					err = writeLayer(layer, batch)
				} else {
					err = writeLayerSorted(layer, batch)
				}
				if err == nil {
					err = batch.Write()
				}
				closeBatch(batch)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkFlushLayersCoalesced(b *testing.B) {
	layers := benchmarkFlushLayers()
	dst := rawdb.NewMemoryDatabase()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := flushLayers(layers, dst); err != nil {
			b.Fatal(err)
		}
	}
}

func TestFlushLayersRecordsCoalescingMetrics(t *testing.T) {
	owner := new(Buffer)
	first := newLayer(bufHash(1), 1)
	owner.putIntoString(first, "hot", []byte("old"))
	owner.putIntoString(first, "first-only", []byte("value"))
	owner.deleteIntoString(first, "deleted")
	second := newLayer(bufHash(2), 2)
	owner.putIntoString(second, "hot", []byte("new"))
	owner.putIntoString(second, "second-only", []byte("value"))

	inputBefore := flushInputOpsCounter.Snapshot().Count()
	outputBefore := flushOutputOpsCounter.Snapshot().Count()
	inputBytesBefore := flushInputBytesCounter.Snapshot().Count()
	outputBytesBefore := flushOutputBytesCounter.Snapshot().Count()
	layersBefore := flushLayersCounter.Snapshot().Count()
	groupsBefore := flushGroupsCounter.Snapshot().Count()

	flushed, err := flushLayers([]*layer{first, second}, rawdb.NewMemoryDatabase())
	if err != nil {
		t.Fatal(err)
	}
	if flushed != 2 {
		t.Fatalf("flushed = %d, want 2", flushed)
	}
	if got := flushInputOpsCounter.Snapshot().Count() - inputBefore; got != 5 {
		t.Fatalf("input ops delta = %d, want 5", got)
	}
	if got := flushOutputOpsCounter.Snapshot().Count() - outputBefore; got != 4 {
		t.Fatalf("output ops delta = %d, want 4", got)
	}
	if got := flushInputBytesCounter.Snapshot().Count() - inputBytesBefore; got != 50 {
		t.Fatalf("input bytes delta = %d, want 50", got)
	}
	if got := flushOutputBytesCounter.Snapshot().Count() - outputBytesBefore; got != 44 {
		t.Fatalf("output bytes delta = %d, want 44", got)
	}
	if got := flushLayersCounter.Snapshot().Count() - layersBefore; got != 2 {
		t.Fatalf("layers delta = %d, want 2", got)
	}
	if got := flushGroupsCounter.Snapshot().Count() - groupsBefore; got != 1 {
		t.Fatalf("groups delta = %d, want 1", got)
	}
}

func TestSelectFlushGroupExtendsOnlyWhileFinalBatchFits(t *testing.T) {
	owner := new(Buffer)
	first := newLayer(bufHash(1), 1)
	owner.putIntoString(first, "hot", bytes.Repeat([]byte{0x11}, 80))
	second := newLayer(bufHash(2), 2)
	owner.putIntoString(second, "hot", bytes.Repeat([]byte{0x22}, 80))

	layers := []*layer{first, second}
	sizes := make([]layerBatchSize, len(layers))
	for i, layer := range layers {
		value, encoded, ops := layerWriteStats(layer)
		sizes[i] = layerBatchSize{value: value, encoded: encoded, ops: ops}
	}
	limits := flushGroupLimits{
		batchValue:   90,
		batchEncoded: 100,
		mergeValue:   250,
		mergeEncoded: 260,
	}
	plan := selectFlushGroup(layers, sizes, 0, limits)
	if plan.merged != nil {
		defer returnFlushMergedOps(plan.merged)
	}
	if plan.end != 2 || plan.extendedLayers != 1 {
		t.Fatalf("extended plan = end %d, extended %d; want 2, 1", plan.end, plan.extendedLayers)
	}
	if plan.merged == nil {
		t.Fatal("extended plan did not retain a coalesced map")
	}
	if got := plan.merged.ops["hot"].value; !bytes.Equal(got, bytes.Repeat([]byte{0x22}, 80)) {
		t.Fatalf("coalesced hot value = %x, want newest value", got)
	}
	if plan.inputValue != 166 || plan.outputValue != 83 {
		t.Fatalf("plan value sizes = input %d, output %d; want 166, 83", plan.inputValue, plan.outputValue)
	}

	unique := newLayer(bufHash(3), 3)
	owner.putIntoString(unique, "new", bytes.Repeat([]byte{0x33}, 80))
	uniqueLayers := []*layer{first, unique}
	for i, layer := range uniqueLayers {
		value, encoded, ops := layerWriteStats(layer)
		sizes[i] = layerBatchSize{value: value, encoded: encoded, ops: ops}
	}
	uniquePlan := selectFlushGroup(uniqueLayers, sizes, 0, limits)
	if uniquePlan.merged != nil {
		defer returnFlushMergedOps(uniquePlan.merged)
	}
	if uniquePlan.end != 1 || uniquePlan.extendedLayers != 0 || uniquePlan.merged != nil {
		t.Fatalf("unique plan = end %d, extended %d, merged %v; want direct one-layer group",
			uniquePlan.end, uniquePlan.extendedLayers, uniquePlan.merged != nil)
	}
}

func TestMergedLayerSizeDeltaMatchesAppliedLayer(t *testing.T) {
	owner := new(Buffer)
	base := newLayer(bufHash(1), 1)
	owner.putIntoString(base, "hot", []byte("old"))
	owner.putIntoString(base, "deleted", []byte("remove-me"))
	owner.putIntoString(base, "durable", []byte("stale"))
	owner.putIntoString(base, "untouched", []byte("keep"))

	next := newLayer(bufHash(2), 2)
	owner.putIntoString(next, "hot", []byte("new-value"))
	owner.deleteIntoString(next, "deleted")
	owner.putIntoString(next, "new", []byte("added"))
	durableValue := []byte("already-on-disk")
	owner.putIntoString(next, "durable", durableValue)
	durableShard := next.shardForString("durable")
	durableShard.mu.Lock()
	durableShard.durableWrites = map[string][]byte{"durable": durableValue}
	durableShard.mu.Unlock()

	merged := borrowFlushMergedOps()
	defer returnFlushMergedOps(merged)
	mergeLayers([]*layer{base}, merged)
	beforeValue, beforeEncoded := mergedLayerWriteStats(merged.ops)
	valueDelta, encodedDelta := mergedLayerSizeDelta(next, merged.ops)
	mergeLayers([]*layer{next}, merged)
	afterValue, afterEncoded := mergedLayerWriteStats(merged.ops)
	if beforeValue+valueDelta != afterValue || beforeEncoded+encodedDelta != afterEncoded {
		t.Fatalf("projected sizes = (%d,%d), applied sizes = (%d,%d)",
			beforeValue+valueDelta, beforeEncoded+encodedDelta, afterValue, afterEncoded)
	}
	if _, ok := merged.ops["durable"]; ok {
		t.Fatal("already-durable newest value remained in final write set")
	}
}

func TestFlushLayersRecordsPhysicalFamilyMetricsAfterCoalescing(t *testing.T) {
	sequenceBefore := flushPhysicalFamilySampleSequence.Swap(0)
	defer flushPhysicalFamilySampleSequence.Store(sequenceBefore)
	owner := new(Buffer)
	commitmentKey := "state-commitment-domain-v1-branch"
	accountKey := "state-account-latest-v1-owner"
	blockKey := "b-height"
	first := newLayer(bufHash(1), 1)
	owner.putIntoString(first, commitmentKey, []byte("old"))
	owner.putIntoString(first, accountKey, []byte("account"))
	second := newLayer(bufHash(2), 2)
	owner.putIntoString(second, commitmentKey, []byte("new"))
	owner.putIntoString(second, blockKey, []byte("block"))

	type snapshot struct {
		family rawdb.PhysicalKeyFamily
		ops    int64
		bytes  int64
	}
	families := []snapshot{
		{family: rawdb.PhysicalKeyFamilyCommitment},
		{family: rawdb.PhysicalKeyFamilyAccountLatest},
		{family: rawdb.PhysicalKeyFamilyBlockBody},
	}
	for i := range families {
		family := families[i].family
		families[i].ops = flushFamilyOpsCounters[family].Snapshot().Count()
		families[i].bytes = flushFamilyBytesCounters[family].Snapshot().Count()
	}

	if _, err := flushLayers([]*layer{first, second}, rawdb.NewMemoryDatabase()); err != nil {
		t.Fatal(err)
	}
	wantBytes := map[rawdb.PhysicalKeyFamily]int64{
		rawdb.PhysicalKeyFamilyCommitment:    int64(len(commitmentKey) + len("new")),
		rawdb.PhysicalKeyFamilyAccountLatest: int64(len(accountKey) + len("account")),
		rawdb.PhysicalKeyFamilyBlockBody:     int64(len(blockKey) + len("block")),
	}
	for _, before := range families {
		if got := flushFamilyOpsCounters[before.family].Snapshot().Count() - before.ops; got != 1 {
			t.Fatalf("%s ops delta = %d, want 1", rawdb.PhysicalKeyFamilyName(before.family), got)
		}
		if got := flushFamilyBytesCounters[before.family].Snapshot().Count() - before.bytes; got != wantBytes[before.family] {
			t.Fatalf("%s bytes delta = %d, want %d", rawdb.PhysicalKeyFamilyName(before.family), got, wantBytes[before.family])
		}
	}
}

func TestFlushUpToRecordsSuccessfulCallMetric(t *testing.T) {
	dst := rawdb.NewMemoryDatabase()
	b := New(dst)
	b.BeginBlock(bufHash(1), 1)
	if err := b.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()

	before := flushCallsCounter.Snapshot().Count()
	if err := b.FlushUpTo(1, dst); err != nil {
		t.Fatal(err)
	}
	if err := b.FlushUpTo(1, dst); err != nil {
		t.Fatal(err)
	}
	if got := flushCallsCounter.Snapshot().Count() - before; got != 1 {
		t.Fatalf("flush calls delta = %d, want 1 successful non-empty call", got)
	}
}

func BenchmarkFlushLayersUncoalescedReference(b *testing.B) {
	layers := benchmarkFlushLayers()
	dst := rawdb.NewMemoryDatabase()
	encodedSize := pebbleBatchHeaderSize
	for _, layer := range layers {
		_, encoded, _ := layerWriteStats(layer)
		encodedSize += encoded
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := dst.NewBatchWithSize(encodedSize + pebbleBatchRecordSlack)
		for _, layer := range layers {
			if err := writeLayer(layer, batch); err != nil {
				b.Fatal(err)
			}
		}
		if err := batch.Write(); err != nil {
			b.Fatal(err)
		}
		batch.Close()
	}
}

func benchmarkFlushLayers() []*layer {
	const (
		layerCount = 5
		hotKeys    = 2000
		uniqueKeys = 3000
	)
	owner := new(Buffer)
	layers := make([]*layer, layerCount)
	value := bytes.Repeat([]byte{0xcd}, 16)
	for layerIndex := range layers {
		layer := newLayer(bufHash(byte(layerIndex+1)), uint64(layerIndex+1))
		for keyIndex := 0; keyIndex < hotKeys; keyIndex++ {
			owner.putIntoString(layer, fmt.Sprintf("hot-%05d", keyIndex), value)
		}
		for keyIndex := 0; keyIndex < uniqueKeys; keyIndex++ {
			owner.putIntoString(layer, fmt.Sprintf("unique-%d-%05d", layerIndex, keyIndex), value)
		}
		layers[layerIndex] = layer
	}
	return layers
}

func TestBufferBatchWritesToCapturedLayerAfterCommit(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)

	b.BeginBlock(bufHash(1), 1)
	batch := b.NewBatch()
	if err := batch.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()

	b.BeginBlock(bufHash(2), 2)
	if err := batch.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, b, []byte("k1"), []byte("v1"))
	mustGet(t, b, []byte("k2"), []byte("v2"))
	b.CommitBlock()

	b.DiscardBlock(bufHash(1))
	mustNotFound(t, b, []byte("k1"))
	mustGet(t, b, []byte("k2"), []byte("v2"))
}

func TestBufferBatchRejectsWriteAfterCapturedLayerDropped(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)

	b.BeginBlock(bufHash(1), 1)
	batch := b.NewBatch()
	if err := batch.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()
	b.DiscardBlock(bufHash(1))

	err := batch.Write()
	if err == nil || !strings.Contains(err.Error(), "target layer is no longer pending") {
		t.Fatalf("batch write after captured layer drop err = %v, want target layer rejection", err)
	}
	mustNotFound(t, b, []byte("k1"))
}

func TestBufferLayerStateTracksLifecycleAndOwnership(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	h, ok := b.NewestInflight()
	if !ok {
		t.Fatal("missing in-flight layer")
	}

	b.mu.RLock()
	if got := b.layerStateLocked(h.l); got != layerInflight {
		b.mu.RUnlock()
		t.Fatalf("new layer state = %d, want in-flight", got)
	}
	b.mu.RUnlock()

	foreign := New(rawdb.NewMemoryDatabase())
	foreign.mu.RLock()
	if got := foreign.layerStateLocked(h.l); got != layerDetached {
		foreign.mu.RUnlock()
		t.Fatalf("foreign layer state = %d, want detached", got)
	}
	foreign.mu.RUnlock()
	if err := foreign.CommitInflight(h); err == nil {
		t.Fatal("foreign buffer accepted in-flight handle")
	}

	batch := b.NewBatch()
	if err := batch.Put([]byte("queued"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()
	b.mu.RLock()
	if got := b.layerStateLocked(h.l); got != layerCommitted {
		b.mu.RUnlock()
		t.Fatalf("promoted layer state = %d, want committed", got)
	}
	b.mu.RUnlock()

	if err := b.FlushUpTo(1, rawdb.NewMemoryDatabase()); err != nil {
		t.Fatal(err)
	}
	b.mu.RLock()
	if got := b.layerStateLocked(h.l); got != layerDetached {
		b.mu.RUnlock()
		t.Fatalf("flushed layer state = %d, want detached", got)
	}
	b.mu.RUnlock()
	if err := batch.Write(); err == nil || !strings.Contains(err.Error(), "target layer is no longer pending") {
		t.Fatalf("queued write after flush err = %v, want stale-target rejection", err)
	}
}

func TestBufferBatchWriteUpToAppliesOnlyEligibleCommittedLayers(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)

	b.BeginBlock(bufHash(1), 1)
	batch := b.NewBatch()
	layerBatch, ok := batch.(interface {
		WriteUpTo(uint64) (int, error)
	})
	if !ok {
		t.Fatal("buffer batch missing WriteUpTo")
	}
	if err := batch.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()

	b.BeginBlock(bufHash(2), 2)
	if err := batch.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()

	remaining, err := layerBatch.WriteUpTo(1)
	if err != nil {
		t.Fatal(err)
	}
	if remaining != 1 {
		t.Fatalf("remaining ops = %d, want 1", remaining)
	}
	mustGet(t, b, []byte("k1"), []byte("v1"))
	mustNotFound(t, b, []byte("k2"))

	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, b, []byte("k2"), []byte("v2"))
}

func TestBufferBatchWriteCommittedDropsStaleActiveLayerOps(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)

	b.BeginBlock(bufHash(1), 1)
	batch := b.NewBatch()
	layerBatch, ok := batch.(interface {
		WriteCommitted(bool) (int, error)
	})
	if !ok {
		t.Fatal("buffer batch missing WriteCommitted")
	}
	if err := batch.Put([]byte("committed"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()

	b.BeginBlock(bufHash(2), 2)
	discardedLayer := b.inflight[len(b.inflight)-1]
	if err := batch.Put([]byte("discarded"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := batch.(*bufferBatch).PutOwnedKeyValue([]byte("discarded-owned"), []byte("v3")); err != nil {
		t.Fatal(err)
	}
	if got := pendingOwnedPuts(discardedLayer); got != 1 {
		t.Fatalf("pending owned puts before discard = %d, want 1", got)
	}
	b.DiscardActive()

	remaining, err := layerBatch.WriteCommitted(true)
	if err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("remaining ops = %d, want 0", remaining)
	}
	if got := pendingOwnedPuts(discardedLayer); got != 0 {
		t.Fatalf("pending owned puts after stale drop = %d, want 0", got)
	}
	mustGet(t, b, []byte("committed"), []byte("v1"))
	mustNotFound(t, b, []byte("discarded"))
}

// Tombstone semantics: Delete makes a key from base appear absent.
func TestBuffer_DeleteTombstonesBaseKey(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("k"), []byte("base-value"))
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	if err := b.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	mustNotFound(t, b, []byte("k"))
	// Re-Put after Delete clears the tombstone.
	if err := b.Put([]byte("k"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, b, []byte("k"), []byte("new"))
}

// Multiple committed layers: newer layer's Put overrides older.
func TestBuffer_LayerStacking(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)

	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("k"), []byte("layer1"))
	b.CommitBlock()
	mustGet(t, b, []byte("k"), []byte("layer1"))

	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("k"), []byte("layer2"))
	b.CommitBlock()
	mustGet(t, b, []byte("k"), []byte("layer2"))

	// Active layer overrides committed layers.
	b.BeginBlock(bufHash(3), 3)
	b.Put([]byte("k"), []byte("active"))
	mustGet(t, b, []byte("k"), []byte("active"))
}

// DiscardActive drops in-progress writes; subsequent reads see prior state.
func TestBuffer_DiscardActive(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("k"), []byte("layer1"))
	b.CommitBlock()

	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("k"), []byte("active-but-doomed"))
	mustGet(t, b, []byte("k"), []byte("active-but-doomed"))
	b.DiscardActive()

	mustGet(t, b, []byte("k"), []byte("layer1"))
}

// DiscardBlock(hash) removes that specific layer only.
func TestBuffer_DiscardBlockRemovesOnlyTargetLayer(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("a"), []byte("1a"))
	b.CommitBlock()

	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("b"), []byte("2b"))
	b.CommitBlock()

	b.BeginBlock(bufHash(3), 3)
	b.Put([]byte("c"), []byte("3c"))
	b.CommitBlock()

	b.DiscardBlock(bufHash(2))

	// Layer 1 and 3 still present; layer 2 gone.
	mustGet(t, b, []byte("a"), []byte("1a"))
	mustGet(t, b, []byte("c"), []byte("3c"))
	mustNotFound(t, b, []byte("b"))

	// Diagnostics: pending blocks list reflects removal.
	pending := b.PendingBlocks()
	if len(pending) != 2 || pending[0] != bufHash(1) || pending[1] != bufHash(3) {
		t.Fatalf("PendingBlocks after DiscardBlock = %v, want [hash1 hash3]", pending)
	}

	// DiscardBlock for an unknown hash is a no-op.
	b.DiscardBlock(bufHash(99))
	if got := len(b.PendingBlocks()); got != 2 {
		t.Fatalf("DiscardBlock(unknown) altered pending: len = %d, want 2", got)
	}
}

// DiscardBlock with a layer at the most-recent index also drops correctly.
func TestBuffer_DiscardBlockTopLayer(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("k"), []byte("v1"))
	b.CommitBlock()

	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("k"), []byte("v2"))
	b.CommitBlock()

	b.DiscardBlock(bufHash(2))
	mustGet(t, b, []byte("k"), []byte("v1"))
}

// Discard drops both active and committed layers.
func TestBuffer_DiscardAll(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("k"), []byte("base"))
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("k"), []byte("layer1"))
	b.CommitBlock()
	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("k"), []byte("active"))

	b.Discard()

	// All layers gone — read falls through to base.
	mustGet(t, b, []byte("k"), []byte("base"))
	if len(b.PendingBlocks()) != 0 {
		t.Fatalf("PendingBlocks after Discard != empty")
	}
}

// CommitBlock without an active layer panics.
func TestBuffer_CommitBlockWithoutActivePanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic from CommitBlock without BeginBlock")
		}
	}()
	b := New(rawdb.NewMemoryDatabase())
	b.CommitBlock()
}

// BeginBlock while a layer is already active panics.
func TestBuffer_DoubleBeginBlockPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic from double BeginBlock")
		}
	}()
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	b.BeginBlock(bufHash(2), 2)
}

// Put without an active layer panics.
func TestBuffer_PutWithoutActivePanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic from Put without BeginBlock")
		}
	}()
	b := New(rawdb.NewMemoryDatabase())
	b.Put([]byte("k"), []byte("v"))
}

// Delete without an active layer panics.
func TestBuffer_DeleteWithoutActivePanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic from Delete without BeginBlock")
		}
	}()
	b := New(rawdb.NewMemoryDatabase())
	b.Delete([]byte("k"))
}

// Flush drains all committed layers oldest-first into the writer, then
// clears them.
func TestBuffer_FlushDrainsOldestFirst(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)

	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("k"), []byte("oldest"))
	b.CommitBlock()

	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("k"), []byte("newest"))
	b.CommitBlock()

	dst := rawdb.NewMemoryDatabase()
	if err := b.Flush(dst); err != nil {
		t.Fatal(err)
	}
	got, err := dst.Get([]byte("k"))
	if err != nil {
		t.Fatalf("dst.Get after Flush: %v", err)
	}
	if !bytes.Equal(got, []byte("newest")) {
		t.Fatalf("Flush oldest-first: dst[k] = %q, want %q", got, "newest")
	}
	if len(b.PendingBlocks()) != 0 {
		t.Fatal("Flush did not clear layers")
	}
}

// Flush of tombstones deletes from the writer.
func TestBuffer_FlushTombstones(t *testing.T) {
	dst := rawdb.NewMemoryDatabase()
	dst.Put([]byte("k"), []byte("present"))

	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	b.Delete([]byte("k"))
	b.CommitBlock()

	if err := b.Flush(dst); err != nil {
		t.Fatal(err)
	}
	if has, _ := dst.Has([]byte("k")); has {
		t.Fatal("Flush tombstone did not delete from writer")
	}
}

// FlushUpTo flushes only layers ≤ cutoff and keeps higher layers in memory.
func TestBuffer_FlushUpTo_FlushesOnlyMatchingLayers(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())

	// Three layers at heights 1, 2, 3.
	hashes := []common.Hash{bufHash(1), bufHash(2), bufHash(3)}
	for i, h := range hashes {
		b.BeginBlock(h, uint64(i+1))
		if err := b.Put([]byte{byte('a' + i)}, []byte{byte('A' + i)}); err != nil {
			t.Fatal(err)
		}
		b.CommitBlock()
	}

	dst := rawdb.NewMemoryDatabase()
	if err := b.FlushUpTo(2, dst); err != nil {
		t.Fatal(err)
	}

	// Layers 1 and 2 flushed, layer 3 still in memory.
	if got, _ := dst.Get([]byte("a")); !bytes.Equal(got, []byte("A")) {
		t.Fatalf("layer 1 not flushed: %q", got)
	}
	if got, _ := dst.Get([]byte("b")); !bytes.Equal(got, []byte("B")) {
		t.Fatalf("layer 2 not flushed: %q", got)
	}
	if has, _ := dst.Has([]byte("c")); has {
		t.Fatalf("layer 3 unexpectedly flushed")
	}

	pending := b.PendingBlocks()
	if len(pending) != 1 || pending[0] != bufHash(3) {
		t.Fatalf("pending = %v, want [hash3]", pending)
	}

	// Buffer still reads layer 3 from memory.
	mustGet(t, b, []byte("c"), []byte("C"))
}

// FlushUpTo stops at the first layer whose number exceeds the cutoff and
// keeps later layers intact. Verifies the loop's "stop at first ineligible"
// invariant: with cutoff=1, layer 2 must NOT be flushed even though cutoff=99
// would have included it — the predicate must stop BEFORE evaluating layer 2.
func TestBuffer_FlushUpTo_StopsAtFirstAboveCutoff(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("a"), []byte("A"))
	b.CommitBlock()
	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("b"), []byte("B"))
	b.CommitBlock()

	dst := rawdb.NewMemoryDatabase()
	if err := b.FlushUpTo(1, dst); err != nil {
		t.Fatal(err)
	}
	// Layer 1 flushed (number=1 ≤ 1), layer 2 kept (number=2 > 1).
	if got, _ := dst.Get([]byte("a")); !bytes.Equal(got, []byte("A")) {
		t.Fatalf("layer 1 not flushed")
	}
	if has, _ := dst.Has([]byte("b")); has {
		t.Fatal("layer 2 unexpectedly flushed (its number exceeds cutoff)")
	}
	if pending := b.PendingBlocks(); len(pending) != 1 || pending[0] != bufHash(2) {
		t.Fatalf("pending = %v, want [hash2]", pending)
	}
}

// FlushUpTo is idempotent.
func TestBuffer_FlushUpTo_Idempotent(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("k"), []byte("v"))
	b.CommitBlock()

	dst := rawdb.NewMemoryDatabase()
	if err := b.FlushUpTo(5, dst); err != nil {
		t.Fatal(err)
	}
	// Second call: zero matching layers (already flushed).
	if err := b.FlushUpTo(5, dst); err != nil {
		t.Fatal(err)
	}
	if len(b.PendingBlocks()) != 0 {
		t.Fatalf("PendingBlocks not empty after flush")
	}
}

// FlushUpTo keeps higher layers rewindable: a layer above the cutoff can
// still be discarded via DiscardBlock after a partial flush.
func TestBuffer_FlushUpTo_KeepsHigherLayersRewindable(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("a"), []byte("flushed"))
	b.CommitBlock()
	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("b"), []byte("orphan"))
	b.CommitBlock()

	// Flush up to 1.
	if err := b.FlushUpTo(1, rawdb.NewMemoryDatabase()); err != nil {
		t.Fatal(err)
	}
	// Discard layer 2 — orphan rewind.
	b.DiscardBlock(bufHash(2))
	mustNotFound(t, b, []byte("b"))
	if got := len(b.PendingBlocks()); got != 0 {
		t.Fatalf("PendingBlocks = %d, want 0 after flush+discard", got)
	}
}

func TestBuffer_FlushUpToBatchesEligibleLayers(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	hashes := []common.Hash{bufHash(1), bufHash(2), bufHash(3)}
	for i, h := range hashes {
		b.BeginBlock(h, uint64(i+1))
		if err := b.Put([]byte("k"), []byte{byte('A' + i)}); err != nil {
			t.Fatal(err)
		}
		b.CommitBlock()
	}

	dst := &countingBatcher{KeyValueStore: rawdb.NewMemoryDatabase()}
	if err := b.FlushUpTo(3, dst); err != nil {
		t.Fatal(err)
	}
	if got := dst.batches.Load(); got != 1 {
		t.Fatalf("NewBatch calls = %d, want 1", got)
	}
	if got := dst.writes.Load(); got != 1 {
		t.Fatalf("batch Write calls = %d, want 1", got)
	}
	if got := dst.ops.Load(); got != 1 {
		t.Fatalf("batch operations = %d, want one final operation", got)
	}
	// Each Set record is kind(1), key length(1), key(1), value length(1),
	// value(1), plus the Pebble header and one-record temporary varint slack.
	// The three layer-local versions collapse to the newest operation.
	if got, want := dst.sizeHint.Load(), int64(pebbleBatchHeaderSize+5+pebbleBatchRecordSlack); got != want {
		t.Fatalf("batch size hint = %d, want encoded size plus scratch %d", got, want)
	}
	got, err := dst.Get([]byte("k"))
	if err != nil {
		t.Fatalf("dst.Get after FlushUpTo: %v", err)
	}
	if !bytes.Equal(got, []byte("C")) {
		t.Fatalf("batched FlushUpTo order = %q, want %q", got, "C")
	}
}

func TestBuffer_FlushUpToCoalescesAcrossMegabyteBoundary(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	for i := 0; i < 2; i++ {
		b.BeginBlock(bufHash(byte(i+1)), uint64(i+1))
		value := bytes.Repeat([]byte{byte('A' + i)}, 600<<10)
		if err := b.Put([]byte("hot-commitment-branch"), value); err != nil {
			t.Fatal(err)
		}
		b.CommitBlock()
	}

	dst := &countingBatcher{KeyValueStore: rawdb.NewMemoryDatabase()}
	if err := b.FlushUpTo(2, dst); err != nil {
		t.Fatal(err)
	}
	if got := dst.batches.Load(); got != 1 {
		t.Fatalf("batches = %d, want one merged batch", got)
	}
	if got := dst.ops.Load(); got != 1 {
		t.Fatalf("batch operations = %d, want one final operation", got)
	}
	got, err := dst.Get([]byte("hot-commitment-branch"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 600<<10 || got[0] != 'B' || got[len(got)-1] != 'B' {
		t.Fatal("merged batch did not retain the newest large value")
	}
}

func TestBuffer_FlushUpToCoalescesFinalOperation(t *testing.T) {
	tests := []struct {
		name      string
		firstPut  bool
		secondPut bool
		want      []byte
	}{
		{name: "put then delete", firstPut: true},
		{name: "delete then put", secondPut: true, want: []byte("new")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := New(rawdb.NewMemoryDatabase())
			b.BeginBlock(bufHash(1), 1)
			if tt.firstPut {
				if err := b.Put([]byte("k"), []byte("old")); err != nil {
					t.Fatal(err)
				}
			} else if err := b.Delete([]byte("k")); err != nil {
				t.Fatal(err)
			}
			b.CommitBlock()

			b.BeginBlock(bufHash(2), 2)
			if tt.secondPut {
				if err := b.Put([]byte("k"), []byte("new")); err != nil {
					t.Fatal(err)
				}
			} else if err := b.Delete([]byte("k")); err != nil {
				t.Fatal(err)
			}
			b.CommitBlock()

			dst := &countingBatcher{KeyValueStore: rawdb.NewMemoryDatabase()}
			if err := dst.Put([]byte("k"), []byte("base")); err != nil {
				t.Fatal(err)
			}
			if err := b.FlushUpTo(2, dst); err != nil {
				t.Fatal(err)
			}
			if got := dst.ops.Load(); got != 1 {
				t.Fatalf("batch operations = %d, want one final operation", got)
			}
			got, err := dst.Get([]byte("k"))
			if tt.want == nil {
				if err == nil {
					t.Fatalf("dst[k] = %q, want deleted", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("dst.Get: %v", err)
			}
			if !bytes.Equal(got, tt.want) {
				t.Fatalf("dst[k] = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestBuffer_FlushUpToMergedBatchFailureKeepsLayers(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	for i, value := range []string{"old", "new"} {
		b.BeginBlock(bufHash(byte(i+1)), uint64(i+1))
		if err := b.Put([]byte("k"), []byte(value)); err != nil {
			t.Fatal(err)
		}
		b.CommitBlock()
	}

	dst := &failingBatcher{KeyValueStore: rawdb.NewMemoryDatabase()}
	if err := b.FlushUpTo(2, dst); !errors.Is(err, errForcedBatchWrite) {
		t.Fatalf("FlushUpTo error = %v, want %v", err, errForcedBatchWrite)
	}
	if pending := b.PendingBlocks(); len(pending) != 2 {
		t.Fatalf("pending layers = %d, want 2 after atomic batch failure", len(pending))
	}
	mustGet(t, b, []byte("k"), []byte("new"))
	if has, err := dst.Has([]byte("k")); err != nil || has {
		t.Fatalf("failed destination Has = (%v, %v), want (false, nil)", has, err)
	}
}

func TestBuffer_FlushUpToCreatesSizedBatchPerOversizeLayer(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	value := bytes.Repeat([]byte{0x7a}, maxFlushBatchValueSize+1)
	for i := 0; i < 3; i++ {
		b.BeginBlock(bufHash(byte(i+1)), uint64(i+1))
		if err := b.Put([]byte{'a' + byte(i)}, value); err != nil {
			t.Fatal(err)
		}
		b.CommitBlock()
	}

	dst := &countingBatcher{KeyValueStore: rawdb.NewMemoryDatabase()}
	if err := b.FlushUpTo(3, dst); err != nil {
		t.Fatal(err)
	}
	if got := dst.batches.Load(); got != 3 {
		t.Fatalf("NewBatchWithSize calls = %d, want one exact-sized batch per oversized layer", got)
	}
	if got := dst.writes.Load(); got != 3 {
		t.Fatalf("batch Write calls = %d, want 3", got)
	}
	wantHint := int64(pebbleBatchHeaderSize + 1 + uvarintSize(1) + 1 + uvarintSize(len(value)) + len(value) + pebbleBatchRecordSlack)
	if got := dst.sizeHint.Load(); got != wantHint {
		t.Fatalf("last batch size hint = %d, want %d", got, wantHint)
	}
}

// drainIterator walks a buffer iterator to completion and returns the
// resulting (key, value) pairs as a slice of two-element string slices. The
// helper exists because every iterator test wants the same compact view of
// the snapshot, and the ethdb.Iterator API is verbose at the use-site.
func drainIterator(t *testing.T, b *Buffer, prefix, start []byte) [][2]string {
	t.Helper()
	it := b.NewIterator(prefix, start)
	defer it.Release()
	var out [][2]string
	for it.Next() {
		out = append(out, [2]string{string(it.Key()), string(it.Value())})
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	return out
}

// NewIterator on an empty buffer with no base writes returns no entries.
func TestBuffer_NewIterator_Empty(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	if got := drainIterator(t, b, nil, nil); len(got) != 0 {
		t.Fatalf("expected 0 entries, got %v", got)
	}
}

// NewIterator surfaces base-only keys sorted, prefix-filtered.
func TestBuffer_NewIterator_BaseOnly(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("dp-allow_pbft"), []byte{0, 0, 0, 0, 0, 0, 0, 1})
	base.Put([]byte("dp-zen_token_id"), []byte{0, 0, 0, 0, 0, 0, 0, 7})
	base.Put([]byte("other-key"), []byte("x"))

	b := New(base)
	got := drainIterator(t, b, []byte("dp-"), nil)
	want := [][2]string{
		{"dp-allow_pbft", "\x00\x00\x00\x00\x00\x00\x00\x01"},
		{"dp-zen_token_id", "\x00\x00\x00\x00\x00\x00\x00\x07"},
	}
	if !equalEntries(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestBuffer_NewIteratorStreamsBaseRows(t *testing.T) {
	base := &countingIteratorStore{KeyValueStore: rawdb.NewMemoryDatabase()}
	for i := 0; i < 2048; i++ {
		key := []byte(fmt.Sprintf("state/%04d", i))
		if err := base.Put(key, bytes.Repeat([]byte{byte(i)}, 1024)); err != nil {
			t.Fatal(err)
		}
	}
	b := New(base)

	it := b.NewIterator([]byte("state/"), nil)
	defer it.Release()
	if base.nextCalls != 0 {
		t.Fatalf("base iterator was consumed eagerly: Next calls = %d, want 0", base.nextCalls)
	}
	if !it.Next() {
		t.Fatalf("first Next failed: %v", it.Error())
	}
	if got := string(it.Key()); got != "state/0000" {
		t.Fatalf("first key = %q, want state/0000", got)
	}
	if base.nextCalls != 1 {
		t.Fatalf("base iterator Next calls after first row = %d, want 1", base.nextCalls)
	}
}

func TestBuffer_SeekPrefixStopsAfterFirstVisibleBaseEntry(t *testing.T) {
	base := &countingIteratorStore{KeyValueStore: rawdb.NewMemoryDatabase()}
	for i := 1; i <= 2048; i++ {
		key := []byte(fmt.Sprintf("idx/%04d", i))
		if err := base.Put(key, []byte("base")); err != nil {
			t.Fatal(err)
		}
	}
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	if err := b.Delete([]byte("idx/0001")); err != nil {
		t.Fatal(err)
	}
	if err := b.Put([]byte("idx/0000"), []byte("overlay")); err != nil {
		t.Fatal(err)
	}
	b.CommitBlock()

	key, value, ok, err := b.SeekPrefix([]byte("idx/"), nil)
	if err != nil || !ok || string(key) != "idx/0000" || string(value) != "overlay" {
		t.Fatalf("seek = (%q,%q,%v,%v), want idx/0000/overlay/true/nil", key, value, ok, err)
	}
	if base.nextCalls != 1 {
		t.Fatalf("base iterator Next calls = %d, want 1 before earlier overlay row wins", base.nextCalls)
	}

	base.nextCalls = 0
	key, value, ok, err = b.SeekPrefix([]byte("idx/"), []byte("1900"))
	if err != nil || !ok || string(key) != "idx/1900" || string(value) != "base" {
		t.Fatalf("bounded seek = (%q,%q,%v,%v), want idx/1900/base/true/nil", key, value, ok, err)
	}
	if base.nextCalls != 1 {
		t.Fatalf("bounded base iterator Next calls = %d, want 1", base.nextCalls)
	}
}

func BenchmarkBufferPrefixFirst(b *testing.B) {
	base, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = base.Close() })
	const entries = 20_000
	for i := 0; i < entries; i++ {
		if err := base.Put([]byte(fmt.Sprintf("history/key/%08d", i)), []byte("value")); err != nil {
			b.Fatal(err)
		}
	}
	buf := New(base)
	prefix := []byte("history/key/")
	start := []byte("00010000")

	b.Run("seek-prefix", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			key, _, ok, err := buf.SeekPrefix(prefix, start)
			if err != nil || !ok || string(key) != "history/key/00010000" {
				b.Fatalf("seek = (%q,%v,%v)", key, ok, err)
			}
		}
	})
	b.Run("streaming-iterator-first", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			it := buf.NewIterator(prefix, start)
			if !it.Next() || string(it.Key()) != "history/key/00010000" {
				b.Fatalf("iterator first = %q err=%v", it.Key(), it.Error())
			}
			it.Release()
		}
	})
}

func BenchmarkReadSnapshotDurablePrefixSeek(b *testing.B) {
	base, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = base.Close() })
	if err := base.Put([]byte("idx/target/0001"), []byte("value")); err != nil {
		b.Fatal(err)
	}
	buf := New(base)
	for blockNum := uint64(1); blockNum <= 256; blockNum++ {
		buf.BeginBlock(bufHash(byte(blockNum)), blockNum)
		if err := buf.Put([]byte(fmt.Sprintf("unrelated/%04d", blockNum)), []byte("value")); err != nil {
			b.Fatal(err)
		}
		buf.CommitBlock()
	}
	snapshot, err := buf.NewReadSnapshotThrough(256)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = snapshot.Close() })
	prefix := []byte("idx/target/")
	b.Run("logical-overlay", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			key, _, ok, err := snapshot.SeekPrefix(prefix, nil)
			if err != nil || !ok || string(key) != "idx/target/0001" {
				b.Fatalf("logical seek = %q/%v/%v", key, ok, err)
			}
		}
	})
	b.Run("durable", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			key, _, ok, err := snapshot.SeekDurablePrefix(prefix, nil)
			if err != nil || !ok || string(key) != "idx/target/0001" {
				b.Fatalf("durable seek = %q/%v/%v", key, ok, err)
			}
		}
	})
}

type countingIteratorStore struct {
	ethdb.KeyValueStore
	nextCalls int
}

func (s *countingIteratorStore) NewIterator(prefix, start []byte) ethdb.Iterator {
	return &countingNextIterator{Iterator: s.KeyValueStore.NewIterator(prefix, start), calls: &s.nextCalls}
}

type countingNextIterator struct {
	ethdb.Iterator
	calls *int
}

func (it *countingNextIterator) Next() bool {
	*it.calls++
	return it.Iterator.Next()
}

// NewIterator merges overlay-only keys (no disk hit) into the result.
func TestBuffer_NewIterator_OverlayOnly(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("dp-current_cycle_number"), []byte("42"))
	b.CommitBlock()

	got := drainIterator(t, b, []byte("dp-"), nil)
	want := [][2]string{{"dp-current_cycle_number", "42"}}
	if !equalEntries(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// Active-layer writes override committed-layer values, which override base.
// The iterator must reflect Get's priority ordering for overlapping keys.
func TestBuffer_NewIterator_LayerOverride(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("dp-allow_pbft"), []byte("base"))

	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("dp-allow_pbft"), []byte("committed"))
	b.CommitBlock()
	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("dp-allow_pbft"), []byte("active"))

	got := drainIterator(t, b, []byte("dp-"), nil)
	want := [][2]string{{"dp-allow_pbft", "active"}}
	if !equalEntries(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// A tombstone in any layer suppresses the base value for that key. This is
// the same contract Get/Has have — the iterator must not silently leak
// deleted entries.
func TestBuffer_NewIterator_TombstoneSuppressesBase(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("dp-foo"), []byte("base-foo"))
	base.Put([]byte("dp-bar"), []byte("base-bar"))

	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Delete([]byte("dp-foo"))
	b.CommitBlock()

	got := drainIterator(t, b, []byte("dp-"), nil)
	want := [][2]string{{"dp-bar", "base-bar"}}
	if !equalEntries(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// `start` skips keys lexicographically smaller than the lower bound. ethdb's
// contract is that `start` is RELATIVE to `prefix` (memorydb computes
// `st := string(append(prefix, start...))`), so calling
// `NewIterator([]byte("dp-"), []byte("m"))` should yield every dp-key >= "dp-m"
// — NOT every key >= "m".
//
// Earlier this test passed `start=[]byte("dp-m")` (caller pre-prepending the
// prefix), which matched a buggy implementation that compared overlay keys
// against bare `start`. That made `NewIterator("dp-", "m")` drop every
// `dp-*` entry because `"dp-..." < "m"`. Codex caught the inversion.
func TestBuffer_NewIterator_StartParameter(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("dp-a"), []byte("a"))
	base.Put([]byte("dp-m"), []byte("m"))
	base.Put([]byte("dp-z"), []byte("z"))

	b := New(base)
	got := drainIterator(t, b, []byte("dp-"), []byte("m"))
	want := [][2]string{
		{"dp-m", "m"},
		{"dp-z", "z"},
	}
	if !equalEntries(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestOverlayStateWalkRangeDoesNotAllocate(t *testing.T) {
	l := newLayer(common.Hash{}, 1)
	overlay := newOverlayState()
	prefix := []byte("dp-")
	start := []byte("m")
	if allocs := testing.AllocsPerRun(1000, func() {
		overlay.walk(l, prefix, start)
	}); allocs != 0 {
		t.Fatalf("empty overlay range walk allocated %.2f objects, want 0", allocs)
	}
}

func TestOverlayStateWalkBuildsReusesAndInvalidatesSortedKeyIndex(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	b.BeginBlock(bufHash(1), 1)
	for i := 0; i < 2048; i++ {
		key := fmt.Sprintf("unrelated/%08d", i)
		if err := b.Put([]byte(key), []byte("bulk")); err != nil {
			t.Fatal(err)
		}
	}
	for key, value := range map[string]string{
		"history/a": "a",
		"history/b": "b",
		"history/c": "c",
	} {
		if err := b.Put([]byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	l := b.inflight[0]

	first := newOverlayState()
	first.walk(l, []byte("history/a"), nil)
	if op, ok := first.m["history/a"]; !ok || op.deleted || string(op.value) != "a" || len(first.m) != 1 {
		t.Fatalf("first prefix result = %+v", first.m)
	}

	type builtIndex struct {
		index *layerPrefixBucketIndex
		data  *string
	}
	built := make(map[int]builtIndex)
	for shardNum := range l.shards {
		shard := &l.shards[shardNum]
		shard.mu.RLock()
		if len(shard.writes)+len(shard.deletes) != 0 {
			index := shard.prefixBucketIndex
			if index == nil || !index.iteratorKeysBuilt || !slices.IsSorted(index.iteratorKeys) {
				shard.mu.RUnlock()
				t.Fatalf("shard %d iterator index was not built and sorted", shardNum)
			}
			built[shardNum] = builtIndex{index: index, data: unsafe.SliceData(index.iteratorKeys)}
		}
		shard.mu.RUnlock()
	}

	second := newOverlayState()
	second.walk(l, []byte("history/b"), nil)
	if op, ok := second.m["history/b"]; !ok || op.deleted || string(op.value) != "b" || len(second.m) != 1 {
		t.Fatalf("second prefix result = %+v", second.m)
	}
	for shardNum, before := range built {
		shard := &l.shards[shardNum]
		shard.mu.RLock()
		index := shard.prefixBucketIndex
		if index != before.index || unsafe.SliceData(index.iteratorKeys) != before.data {
			shard.mu.RUnlock()
			t.Fatalf("shard %d rebuilt the sorted index for a second prefix", shardNum)
		}
		shard.mu.RUnlock()
	}

	// Replacing an existing key preserves sorted membership and keeps the index.
	targetShard := int(layerShardIndexString("history/a"))
	before := built[targetShard]
	if err := b.Put([]byte("history/a"), []byte("a2")); err != nil {
		t.Fatal(err)
	}
	shard := &l.shards[targetShard]
	shard.mu.RLock()
	if shard.prefixBucketIndex != before.index || !shard.prefixBucketIndex.iteratorKeysBuilt {
		shard.mu.RUnlock()
		t.Fatal("existing-key replacement invalidated the sorted index")
	}
	shard.mu.RUnlock()

	// A new key invalidates only its shard; the next prefix walk rebuilds it and
	// must surface the new entry.
	var newKey string
	for i := 0; ; i++ {
		candidate := fmt.Sprintf("history/new-%d", i)
		if int(layerShardIndexString(candidate)) == targetShard {
			newKey = candidate
			break
		}
	}
	if err := b.Put([]byte(newKey), []byte("new")); err != nil {
		t.Fatal(err)
	}
	shard.mu.RLock()
	if shard.prefixBucketIndex.iteratorKeysBuilt {
		shard.mu.RUnlock()
		t.Fatal("new key did not invalidate its shard's sorted index")
	}
	shard.mu.RUnlock()

	third := newOverlayState()
	third.walk(l, []byte(newKey), nil)
	if op, ok := third.m[newKey]; !ok || op.deleted || string(op.value) != "new" || len(third.m) != 1 {
		t.Fatalf("rebuilt prefix result = %+v", third.m)
	}
	shard.mu.RLock()
	if !shard.prefixBucketIndex.iteratorKeysBuilt {
		shard.mu.RUnlock()
		t.Fatal("prefix walk did not rebuild invalidated sorted index")
	}
	shard.mu.RUnlock()
}

func BenchmarkOverlayStateWalkExactPrefix(b *testing.B) {
	const keyCount = 64 << 10
	l := newLayer(common.Hash{}, 1)
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("history-index/%08d", i)
		shard := l.shardForString(key)
		if shard.writes == nil {
			shard.writes = make(map[string][]byte)
		}
		shard.writes[key] = []byte("value")
	}
	prefix := fmt.Appendf(nil, "history-index/%08d", keyCount/2)

	// Build the index outside the timed region.
	newOverlayState().walk(l, prefix, nil)
	b.Run("indexed", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			newOverlayState().walk(l, prefix, nil)
		}
	})
	b.Run("full_scan_reference", func(b *testing.B) {
		pfx := string(prefix)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			overlay := newOverlayState()
			for shardNum := range l.shards {
				shard := &l.shards[shardNum]
				shard.mu.RLock()
				overlay.walkMapsLocked(shard, pfx, "")
				shard.mu.RUnlock()
			}
		}
	})
}

// Regression test for the overlay-start bug: prefix-only entries that sit
// inside the [prefix+start, prefix\xff) range must still surface (writes) or
// mask base (tombstones), even when prefix < start in byte order. With the
// pre-fix implementation `NewIterator([]byte("dp-"), []byte("m"))` saw the
// active layer's overlay key `dp-zen_token_id` compared against bare "m" and
// dropped (because "d" < "m"), and a tombstone on `dp-zen_token_id` likewise
// failed to mask the base value. This test pins the corrected semantics.
func TestBuffer_NewIterator_StartHonoredForOverlay(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("dp-allow_pbft"), []byte("base"))
	base.Put([]byte("dp-zen_token_id"), []byte("base-zen"))

	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	// Overlay write at "dp-zen_token_id" — must override the base value when
	// start=m places "dp-zen_token_id" inside the range.
	b.Put([]byte("dp-zen_token_id"), []byte("overlay-zen"))
	// Overlay tombstone outside the [dp-m,) window — must NOT mask
	// "dp-allow_pbft" because the iterator is bounded.
	b.Delete([]byte("dp-allow_pbft"))
	b.CommitBlock()

	got := drainIterator(t, b, []byte("dp-"), []byte("m"))
	want := [][2]string{
		{"dp-zen_token_id", "overlay-zen"},
	}
	if !equalEntries(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}

	// And a complementary case: with start in the dp-allow_pbft window, the
	// tombstone must mask the base entry, demonstrating overlay & base
	// suppression both still work when the lower bound is inside the prefix.
	gotFull := drainIterator(t, b, []byte("dp-"), nil)
	wantFull := [][2]string{
		{"dp-zen_token_id", "overlay-zen"},
	}
	if !equalEntries(gotFull, wantFull) {
		t.Fatalf("with start=nil expected only overlay-zen (tombstone masks base allow_pbft), got %q", gotFull)
	}
}

// Release nils the snapshot so subsequent Next/Key calls are no-ops. Mostly
// a smoke check that we don't panic after release.
func TestBuffer_NewIterator_Release(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	base.Put([]byte("dp-a"), []byte("a"))
	b := New(base)
	it := b.NewIterator([]byte("dp-"), nil)
	if !it.Next() {
		t.Fatal("expected at least one entry")
	}
	it.Release()
	if it.Next() {
		t.Fatal("Next after Release should return false")
	}
	if k := it.Key(); k != nil {
		t.Fatalf("Key after Release: got %v, want nil", k)
	}
}

func equalEntries(a, b [][2]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i][0] != b[i][0] || a[i][1] != b[i][1] {
			return false
		}
	}
	return true
}

// Buffer satisfies the ethdb.KeyValueReader and Writer interfaces in shape.
func TestBuffer_SatisfiesEthdbInterfaces(t *testing.T) {
	b := New(rawdb.NewMemoryDatabase())
	// Compile-time assertions inside the test:
	var _ interface {
		Get([]byte) ([]byte, error)
		Has([]byte) (bool, error)
	} = b
	var _ interface {
		Put([]byte, []byte) error
		Delete([]byte) error
	} = b

	// Sanity: ErrNotFound is non-nil.
	if errors.Is(nil, ErrNotFound) {
		t.Fatal("ErrNotFound check broken")
	}
}

func TestBuffer_GetWithPresence(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	if err := base.Put([]byte("base"), []byte("durable")); err != nil {
		t.Fatal(err)
	}
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	if err := b.Put([]byte("overlay"), []byte("buffered")); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete([]byte("base")); err != nil {
		t.Fatal(err)
	}

	checks := []struct {
		key     string
		want    string
		present bool
	}{
		{key: "overlay", want: "buffered", present: true},
		{key: "base", present: false},
		{key: "missing", present: false},
	}
	for _, check := range checks {
		value, present, err := b.GetWithPresence([]byte(check.key))
		if err != nil || present != check.present || string(value) != check.want {
			t.Errorf("GetWithPresence(%q) = %q/%v/%v, want %q/%v/nil", check.key, value, present, err, check.want, check.present)
		}
	}
}

func TestBuffer_GetWithPresenceSurfacesBaseFailure(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	if err := base.Put([]byte("present"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("point read failed")
	b := New(pointReadFailureReader{KeyValueReader: base, err: wantErr})
	value, present, err := b.GetWithPresence([]byte("present"))
	if value != nil || present || !errors.Is(err, wantErr) {
		t.Fatalf("GetWithPresence = %q/%v/%v, want nil/false/%v", value, present, err, wantErr)
	}
}

// TestBuffer_FlushUpToDoesNotBlockReaders is the regression guard for the
// lock-free flush fix. Before the fix, FlushUpTo held b.mu (write lock) for
// the FULL duration of disk I/O, so a concurrent reader — the
// LoadDynamicProperties(bc.buffer) path every applyBlock runs in its prologue
// — blocked until the flush finished (the ~2x slowdown in the single-SR
// maintenance test). Now FlushUpTo only holds b.mu briefly to snapshot and to
// drop layers; the disk I/O runs lock-free, so a reader must proceed even
// while a flush is parked mid-write.
func TestBuffer_FlushUpToDoesNotBlockReaders(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("dp-k1"), []byte("v1"))
	b.CommitBlock()

	w := newBlockingWriter()

	flushDone := make(chan struct{})
	go func() {
		_ = b.FlushUpTo(1, w)
		close(flushDone)
	}()

	// Wait until FlushUpTo is mid-Put. With the lock-free fix this is during
	// the disk I/O phase, holding only flushMu — not b.mu.
	<-w.started

	// A reader on the buffer (same lock the DP scan takes) must NOT block.
	readDone := make(chan struct{})
	go func() {
		_, _ = b.Get([]byte("dp-k1"))
		close(readDone)
	}()

	select {
	case <-readDone:
		// Expected: reader proceeds concurrently with the in-flight flush.
	case <-time.After(2 * time.Second):
		t.Fatal("Get blocked while FlushUpTo was mid-I/O — lock-free flush regressed")
	}

	close(w.release)
	<-flushDone
}

// TestBuffer_FlushUpToDoesNotBlockIterator is the NewIterator analogue — the
// exact call the DP scan makes (LoadDynamicProperties -> IterateDynamicProperties
// -> Buffer.NewIterator). It must proceed concurrently with an in-flight flush.
func TestBuffer_FlushUpToDoesNotBlockIterator(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("dp-k1"), []byte("v1"))
	b.CommitBlock()

	w := newBlockingWriter()

	flushDone := make(chan struct{})
	go func() {
		_ = b.FlushUpTo(1, w)
		close(flushDone)
	}()
	<-w.started

	iterDone := make(chan struct{})
	go func() {
		it := b.NewIterator([]byte("dp-"), nil)
		it.Release()
		close(iterDone)
	}()

	select {
	case <-iterDone:
	case <-time.After(2 * time.Second):
		t.Fatal("NewIterator blocked while FlushUpTo was mid-I/O — lock-free flush regressed")
	}

	close(w.release)
	<-flushDone
}

// TestBuffer_FlushUpToPreservesConcurrentCommit verifies the count-based drop
// is correct when CommitBlock appends a new layer during the lock-free I/O
// window: only the flushed prefix is removed, the freshly-committed tail layer
// survives and remains readable.
func TestBuffer_FlushUpToPreservesConcurrentCommit(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	b.BeginBlock(bufHash(1), 1)
	b.Put([]byte("dp-old"), []byte("v1"))
	b.CommitBlock()

	w := newBlockingWriter()

	flushDone := make(chan struct{})
	go func() {
		_ = b.FlushUpTo(1, w)
		close(flushDone)
	}()
	<-w.started // flush is mid-I/O on layer 1, holding only flushMu

	// Append a new committed layer while the flush is in flight.
	b.BeginBlock(bufHash(2), 2)
	b.Put([]byte("dp-new"), []byte("v2"))
	b.CommitBlock()

	close(w.release)
	<-flushDone

	// Layer 1 was flushed + dropped; layer 2 (committed mid-flush) survives.
	mustGet(t, b, []byte("dp-new"), []byte("v2"))
	if pending := b.PendingBlocks(); len(pending) != 1 || pending[0] != bufHash(2) {
		t.Fatalf("after flush: pending = %v, want [hash2]", pending)
	}
}

func TestBufferBatchTargetRunsSlidingPrefixAndInterior(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	b := New(base)
	batch := b.NewBatch().(*bufferBatch)

	// Simulate a sliding 20-block window over 120 blocks to exercise both
	// O(1) prefix consumption and amortized prefix compaction.
	const (
		totalBlocks = 120
		window      = 20
		opsPerBlock = 40
	)
	expected := make(map[string][]byte)
	for num := uint64(1); num <= totalBlocks; num++ {
		var h common.Hash
		binary.BigEndian.PutUint64(h[:8], num)
		b.BeginBlock(h, num)
		for j := 0; j < opsPerBlock; j++ {
			k := fmt.Sprintf("k-%04d-%02d", num, j)
			v := []byte(fmt.Sprintf("v-%d-%d", num, j))
			if j%7 == 0 {
				if err := batch.PutOwnedValue([]byte(k), v); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := batch.Put([]byte(k), v); err != nil {
					t.Fatal(err)
				}
			}
			expected[k] = v
		}
		b.CommitBlock()

		if num > window {
			cutoff := num - window
			rem, err := batch.WriteUpTo(cutoff)
			if err != nil {
				t.Fatalf("WriteUpTo(%d): %v", cutoff, err)
			}
			wantRem := window * opsPerBlock
			if rem != wantRem {
				t.Fatalf("block %d: remaining = %d, want %d", num, rem, wantRem)
			}
			minRem, ok := batch.MinRemainingLayerNumber()
			if !ok || minRem != cutoff+1 {
				t.Fatalf("block %d: MinRemainingLayerNumber = (%d,%v), want (%d,true)", num, minRem, ok, cutoff+1)
			}
			// Verify no-match WriteUpTo keeps state intact without scanning ops.
			rem2, err := batch.WriteUpTo(cutoff)
			if err != nil || rem2 != wantRem {
				t.Fatalf("noop WriteUpTo(%d) = (%d,%v), want (%d,nil)", cutoff, rem2, err, wantRem)
			}
			if err := b.FlushUpTo(cutoff, base); err != nil {
				t.Fatalf("FlushUpTo(%d): %v", cutoff, err)
			}
		}
	}

	// Verify Replay sees only unconsumed remaining ops (last `window` blocks).
	replayDB := rawdb.NewMemoryDatabase()
	if err := batch.Replay(replayDB); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if _, err := replayDB.Get([]byte("k-0001-00")); err == nil {
		t.Fatal("Replay emitted already-consumed op from block 1")
	}
	if got, err := replayDB.Get([]byte(fmt.Sprintf("k-%04d-00", totalBlocks))); err != nil || string(got) != fmt.Sprintf("v-%d-0", totalBlocks) {
		t.Fatalf("Replay missing latest op: (%q,%v)", got, err)
	}

	// Drain remaining ops.
	rem, err := batch.WriteCommitted(false)
	if err != nil || rem != 0 {
		t.Fatalf("final WriteCommitted = (%d,%v), want (0,nil)", rem, err)
	}
	if batch.ValueSize() != 0 {
		t.Fatalf("drained ValueSize = %d, want 0", batch.ValueSize())
	}
	if _, ok := batch.MinRemainingLayerNumber(); ok {
		t.Fatal("drained batch still reported MinRemainingLayerNumber")
	}
	for k, want := range expected {
		mustGet(t, b, []byte(k), want)
	}
	batch.Close()

	// Exercise interior consumption path:
	// 1) Queue ops across layers 1, 2, 3 (committed), then DiscardBlock(layer 2)
	//    and keep layer 3 > cutoff while layer 1 <= cutoff; WriteCommitted(true)
	//    drops the detached interior layer 2 while keeping inflight layer 4.
	// 2) Interleaved [layer3, layer1, layer3] via whitebox swap verifies
	//    ensureRunsValid + interior apply + coalescing kept runs.
	b2 := New(rawdb.NewMemoryDatabase())
	batch2 := b2.NewBatch().(*bufferBatch)
	b2.BeginBlock(bufHash(0x01), 1)
	if err := batch2.Put([]byte("l1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	b2.CommitBlock()
	b2.BeginBlock(bufHash(0x02), 2)
	if err := batch2.Put([]byte("l2-stale"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	b2.CommitBlock()
	b2.BeginBlock(bufHash(0x03), 3)
	if err := batch2.Put([]byte("l3-a"), []byte("v3a")); err != nil {
		t.Fatal(err)
	}
	if err := batch2.Put([]byte("l3-b"), []byte("v3b")); err != nil {
		t.Fatal(err)
	}
	b2.CommitBlock()
	// Reorder ops so layer 1 is in the interior between two layer 3 ops:
	// [l3-a, l2-stale, l1, l3-b].
	batch2.ops[0], batch2.ops[2] = batch2.ops[2], batch2.ops[0]
	b2.DiscardBlock(bufHash(0x02))
	// With dropStale=false, detached layer 2 must fail atomically without applying l1.
	if rem, err := batch2.WriteUpTo(1); err == nil || rem != 4 {
		t.Fatalf("strict interior stale WriteUpTo(1) = (%d,%v), want (4,err)", rem, err)
	}
	if _, err := b2.Get([]byte("l1")); err == nil {
		t.Fatal("strict WriteUpTo applied op despite detached layer")
	}
	// With dropStale=true via writeFiltered (cutoff=1), l1 is applied, l2-stale is
	// dropped, and both l3-a and l3-b remain coalesced.
	if rem, err := batch2.writeFiltered(func(l *layer) bool { return l.number <= 1 }, true); err != nil || rem != 2 {
		t.Fatalf("interior dropStale writeFiltered = (%d,%v), want (2,nil)", rem, err)
	}
	mustGet(t, b2, []byte("l1"), []byte("v1"))
	if _, err := b2.Get([]byte("l2-stale")); err == nil {
		t.Fatal("detached layer 2 op was not dropped")
	}
	if minRem, ok := batch2.MinRemainingLayerNumber(); !ok || minRem != 3 {
		t.Fatalf("interior MinRemaining = (%d,%v), want (3,true)", minRem, ok)
	}
	if len(batch2.runs) != 1 || batch2.runs[0].end-batch2.runs[0].start != 2 {
		t.Fatalf("expected coalesced single remaining run of len 2, got %+v", batch2.runs)
	}
	rem, err = batch2.WriteCommitted(false)
	if err != nil || rem != 0 {
		t.Fatalf("remaining WriteCommitted = (%d,%v), want (0,nil)", rem, err)
	}
	mustGet(t, b2, []byte("l3-a"), []byte("v3a"))
	mustGet(t, b2, []byte("l3-b"), []byte("v3b"))
	batch2.Close()
}

func BenchmarkBufferBatchWriteUpToSlidingWindow(b *testing.B) {
	const (
		window      = 20
		opsPerBlock = 250
	)
	keys := make([]string, opsPerBlock)
	for i := range keys {
		keys[i] = fmt.Sprintf("state-kv-latest-v2-win-%06d", i)
	}
	val := []byte("value-payload-32-bytes-012345678")

	base := rawdb.NewMemoryDatabase()
	buf := New(base)
	batch := buf.NewBatch().(*bufferBatch)
	nextNum := uint64(1)
	for i := 0; i < window; i++ {
		var h common.Hash
		binary.BigEndian.PutUint64(h[:8], nextNum)
		buf.BeginBlock(h, nextNum)
		for _, k := range keys {
			_ = batch.PutStringOwnedValue(k, val)
		}
		buf.CommitBlock()
		nextNum++
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var h common.Hash
		binary.BigEndian.PutUint64(h[:8], nextNum)
		buf.BeginBlock(h, nextNum)
		for _, k := range keys {
			_ = batch.PutStringOwnedValue(k, val)
		}
		buf.CommitBlock()
		cutoff := nextNum - window
		if _, err := batch.WriteUpTo(cutoff); err != nil {
			b.Fatal(err)
		}
		buf.DiscardBlock(func() common.Hash {
			var old common.Hash
			binary.BigEndian.PutUint64(old[:8], cutoff)
			return old
		}())
		nextNum++
	}
}
