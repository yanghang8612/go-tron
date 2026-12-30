package pebbledb

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
)

func newRecoveryShard(t *testing.T, s SSTIngestSession, name string, keys ...string) SSTShardWriter {
	t.Helper()
	w, err := s.NewShardWriter(name)
	mustSucceed(t, err)
	for _, k := range keys {
		mustSucceed(t, w.Put([]byte(k), []byte("v")))
	}
	return w
}

func TestIngestFinishPublishesAfterRegistration(t *testing.T) {
	for _, target := range []ethdb.KeyValueStore{memorydb.New(), openLifecycleDB(t)} {
		s, err := OpenSSTIngestSession(target, SSTWriterOptions{})
		mustSucceed(t, err)
		defer s.Abort()
		w := newRecoveryShard(t, s, "one", "a")
		var session, shard *sync.Mutex
		var finished func() bool
		switch sw := w.(type) {
		case *pebbleSSTShardWriter:
			session, shard, finished = &sw.session.mu, &sw.mu, sw.finished.Load
		case *batchFallbackShardWriter:
			session, shard, finished = &sw.session.mu, &sw.mu, sw.finished.Load
		default:
			t.Fatal("unexpected writer")
		}
		// Hold the registration lock while the shard finalizes its local data.
		session.Lock()
		done := make(chan error, 1)
		go func() { done <- w.Finish() }()
		deadline := time.Now().Add(3 * time.Second)
		for shard.TryLock() {
			shard.Unlock()
			if time.Now().After(deadline) {
				session.Unlock()
				t.Fatal("Finish did not enter writer")
			}
			runtime.Gosched()
		}
		early := finished()
		session.Unlock()
		mustSucceed(t, <-done)
		if early || !finished() {
			t.Fatal("completion published outside registration")
		}
		stats, err := s.Commit()
		if err != nil || stats.EntriesWritten != 1 {
			t.Fatalf("commit %+v %v", stats, err)
		}
		if ok, err := target.Has([]byte("a")); err != nil || !ok {
			t.Fatalf("missing row %v %v", ok, err)
		}
	}
}

func TestIngestRejectsAbortedAndOverlappingShards(t *testing.T) {
	for _, target := range []ethdb.KeyValueStore{memorydb.New(), openLifecycleDB(t)} {
		for _, abort := range []bool{false, true} {
			s, err := OpenSSTIngestSession(target, SSTWriterOptions{})
			mustSucceed(t, err)
			w := newRecoveryShard(t, s, "first", "a", "c")
			mustSucceed(t, w.Finish())
			if abort {
				w.Abort()
			} else {
				mustSucceed(t, newRecoveryShard(t, s, "overlap", "b").Finish())
			}
			if _, err := s.Commit(); err == nil {
				t.Fatalf("accepted invalid session abort=%v", abort)
			}
			if ok, err := target.Has([]byte("a")); err != nil || ok {
				t.Fatalf("partial write %v %v", ok, err)
			}
			mustSucceed(t, s.Abort())
		}
	}
}

func TestIngestShardFailureClosesOpenSST(t *testing.T) {
	s, err := OpenSSTIngestSession(openLifecycleDB(t), SSTWriterOptions{})
	mustSucceed(t, err)
	defer s.Abort()
	good := newRecoveryShard(t, s, "open", "a").(*pebbleSSTShardWriter)
	file := good.current
	bad := newRecoveryShard(t, s, "bad", "c")
	if err := bad.Put([]byte("b"), nil); err == nil {
		t.Fatal("unsorted input accepted")
	}
	if err := bad.Finish(); err == nil {
		t.Fatal("bad Finish succeeded")
	}
	if _, err := s.Commit(); !errors.Is(err, errSSTWriterUnsortedKey) {
		t.Fatalf("commit %v", err)
	}
	if !file.closed || good.current != nil || !good.aborted.Load() {
		t.Fatal("open SST not aborted")
	}
	if _, err := os.Stat(file.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging file %v", err)
	}
}

type closeCountingBatch struct {
	ethdb.Batch
	closes  int
	failure error
}

func (b *closeCountingBatch) Write() error { return b.failure }
func (b *closeCountingBatch) Close()       { b.closes++ }
func TestFallbackIngestWriteFailureClosesEachBatchOnce(t *testing.T) {
	s, err := OpenSSTIngestSession(memorydb.New(), SSTWriterOptions{})
	mustSucceed(t, err)
	w := newRecoveryShard(t, s, "batch", "a").(*batchFallbackShardWriter)
	mustSucceed(t, w.Finish())
	w.batches[0].Close()
	first, second, third := &closeCountingBatch{}, &closeCountingBatch{failure: io.ErrClosedPipe}, &closeCountingBatch{}
	w.batches = []ethdb.Batch{first, second, third}
	if _, err := s.Commit(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("commit %v", err)
	}
	mustSucceed(t, s.Abort())
	if first.closes != 1 || second.closes != 1 || third.closes != 1 {
		t.Fatalf("closes %d/%d/%d", first.closes, second.closes, third.closes)
	}
}

func TestMaintenanceHalfOpenOverlap(t *testing.T) {
	p := maintenanceTestPebble(t, t.TempDir(), false)
	defer p.Close()
	mustSucceed(t, p.DeleteRange([]byte("a"), []byte("b"), pebble.NoSync))
	mustSucceed(t, p.Flush())
	mustSucceed(t, p.Set([]byte("c"), []byte("v"), pebble.NoSync))
	mustSucceed(t, p.Flush())
	m := &MaintenanceDB{db: p}
	for _, bounds := range [][2]string{{"a", "b"}, {"b", "c"}, {"c", "d"}} {
		info, err := m.Inspect([]byte(bounds[0]), []byte(bounds[1]))
		mustSucceed(t, err)
		if (info.OverlappingTableBytes == 0) != (bounds[0] == "b") {
			t.Fatalf("overlap %v %+v", bounds, info)
		}
	}
}

func TestMaintenanceSampleStopsAtLimit(t *testing.T) {
	p, err := pebble.Open(t.TempDir(), &pebble.Options{Merger: &pebble.Merger{Name: "sample.closer", Merge: func([]byte, []byte) (pebble.ValueMerger, error) { return failingMergeCloser{}, nil }}})
	mustSucceed(t, err)
	defer p.Close()
	mustSucceed(t, p.Set([]byte("a"), []byte("v"), pebble.NoSync))
	mustSucceed(t, p.Merge([]byte("b"), []byte("v"), pebble.NoSync))
	m := &MaintenanceDB{db: p}
	if got, err := m.SamplePrefixHashes([]byte("a"), []byte("c"), 1); err != nil || len(got) != 1 {
		t.Fatalf("read beyond first sample %+v %v", got, err)
	}
	if _, err := m.SamplePrefixHashes([]byte("a"), []byte("c"), 2); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("second sample did not trigger cleanup error %v", err)
	}
}

func TestLegacyL6CompactsSingleEmptyKey(t *testing.T) {
	db := openLifecycleDB(t)
	path := filepath.Join(t.TempDir(), "empty.sst")
	f, err := vfs.Default.Create(path)
	mustSucceed(t, err)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{Comparer: exactPointComparer, Compression: pebble.SnappyCompression})
	mustSucceed(t, w.Set([]byte{}, []byte("value")))
	mustSucceed(t, w.Close())
	mustSucceed(t, db.Ingest([]string{path}))
	res, err := db.CompactLegacyL6SSTs(t.Context(), LegacyL6CompactOptions{})
	if err != nil || res.TargetFiles != 1 || res.RangesCompacted != 1 {
		t.Fatalf("rewrite %+v %v", res, err)
	}
	if got, err := db.Get(nil); err != nil || string(got) != "value" {
		t.Fatalf("empty key %q %v", got, err)
	}
}
