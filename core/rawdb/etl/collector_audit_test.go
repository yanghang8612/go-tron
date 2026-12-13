package etl

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"runtime"
	"testing"
)

type inspectingWriter struct {
	onFirstPut func()
	firstSeen  bool
	puts       map[string][]byte
	deletes    map[string]struct{}
	order      []string
}

func newInspectingWriter(onFirstPut func()) *inspectingWriter {
	return &inspectingWriter{
		onFirstPut: onFirstPut,
		puts:       make(map[string][]byte),
		deletes:    make(map[string]struct{}),
	}
}

func (w *inspectingWriter) Put(key, value []byte) error {
	if !w.firstSeen {
		w.firstSeen = true
		if w.onFirstPut != nil {
			w.onFirstPut()
		}
	}
	k := string(key)
	w.puts[k] = append([]byte(nil), value...)
	delete(w.deletes, k)
	w.order = append(w.order, k)
	return nil
}

func (w *inspectingWriter) Delete(key []byte) error {
	if !w.firstSeen {
		w.firstSeen = true
		if w.onFirstPut != nil {
			w.onFirstPut()
		}
	}
	k := string(key)
	delete(w.puts, k)
	w.deletes[k] = struct{}{}
	w.order = append(w.order, k)
	return nil
}

// TestCollectorReleasesBuffersBeforeMergeAndRetriesOnInterrupt covers STORAGE-07(a):
// disk-backed Load/Iterate must release c.rows, c.rowBuffer, and c.arena BEFORE
// writer.Put is first invoked, while staying retryable if mergeRuns is interrupted.
func TestCollectorReleasesBuffersBeforeMergeAndRetriesOnInterrupt(t *testing.T) {
	c, err := NewCollector(Options{
		TempDir:       t.TempDir(),
		BufferLimit:   2048,
		MaxMergeFanIn: 4,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	defer c.Close()

	const total = 300
	expected := make(map[string][]byte, total)
	for i := 0; i < total; i++ {
		idx := (i * 73) % total
		var k [8]byte
		var v [32]byte
		binary.BigEndian.PutUint64(k[:], uint64(idx))
		binary.BigEndian.PutUint64(v[:8], uint64(i))
		if err := c.PutEncoded(len(k), len(v), func(kd, vd []byte) {
			copy(kd, k[:])
			copy(vd, v[:])
		}); err != nil {
			t.Fatalf("PutEncoded[%d]: %v", i, err)
		}
		expected[string(k[:])] = append([]byte(nil), v[:]...)
	}
	if len(c.runFiles) < 2 {
		t.Fatalf("expected spilled runs, got %d", len(c.runFiles))
	}
	if c.arena == nil {
		t.Fatal("expected arena allocated before Load")
	}

	// First attempt: interrupt during mergeRuns, verifying rows/arena are already
	// released even on the interrupted attempt.
	interruptNow := false
	checks := 0
	w1 := newInspectingWriter(func() {
		if c.rows != nil || c.rowBuffer != nil || c.arena != nil {
			t.Errorf("collection buffers still retained during mergeRuns: rows=%v rowBuffer=%v arena=%v",
				c.rows != nil, c.rowBuffer != nil, c.arena != nil)
		}
		interruptNow = true
	})
	_, err = c.LoadInterruptible(w1, func() bool {
		checks++
		return interruptNow || checks > 4
	})
	if !errors.Is(err, ErrLoadInterrupted) {
		t.Fatalf("first LoadInterruptible err = %v, want ErrLoadInterrupted", err)
	}
	if c.rows != nil || c.rowBuffer != nil || c.arena != nil {
		t.Fatalf("buffers not released after final spill: rows=%v rowBuffer=%v arena=%v",
			c.rows != nil, c.rowBuffer != nil, c.arena != nil)
	}

	// Retry LoadInterruptible to completion without interruption.
	var checkedOnRetry bool
	w2 := newInspectingWriter(func() {
		checkedOnRetry = true
		if c.rows != nil || c.rowBuffer != nil || c.arena != nil {
			t.Errorf("collection buffers retained on retry: rows=%v rowBuffer=%v arena=%v",
				c.rows != nil, c.rowBuffer != nil, c.arena != nil)
		}
	})
	stats, err := c.LoadInterruptible(w2, nil)
	if err != nil {
		t.Fatalf("retry LoadInterruptible: %v", err)
	}
	if !checkedOnRetry {
		t.Fatal("writer.Put was never called on retry")
	}
	if int(stats.Applied) != len(expected) || len(w2.puts) != len(expected) {
		t.Fatalf("applied=%d puts=%d, want %d", stats.Applied, len(w2.puts), len(expected))
	}
	for i := 1; i < len(w2.order); i++ {
		if w2.order[i-1] >= w2.order[i] {
			t.Fatalf("output not strictly sorted at %d: %x >= %x", i, w2.order[i-1], w2.order[i])
		}
	}
	for k, want := range expected {
		if got := w2.puts[k]; !bytes.Equal(got, want) {
			t.Fatalf("key %x = %x, want %x", k, got, want)
		}
	}
}

// TestCollectorMultiPassBoundedFanInMatchesSinglePass covers STORAGE-07(b):
// multi-pass k-way merge with >MaxMergeFanIn runs (150+ runs) with overlapping
// duplicate puts and deletes produces byte-identical latest-write-wins sorted
// output to single-pass merge and cleans up all temp files on Close().
func TestCollectorMultiPassBoundedFanInMatchesSinglePass(t *testing.T) {
	runWithFanIn := func(fanIn int) (*inspectingWriter, Stats, string) {
		t.Helper()
		parent := t.TempDir()
		c, err := NewCollector(Options{
			TempDir:       parent,
			BufferLimit:   512,
			MaxMergeFanIn: fanIn,
		})
		if err != nil {
			t.Fatalf("NewCollector(fanIn=%d): %v", fanIn, err)
		}
		workDir := c.TempDir()

		// Produce 150+ spill runs with overlapping keys, overwrites, and deletes.
		const (
			numKeys = 250
			numOps  = 1800
		)
		for i := 0; i < numOps; i++ {
			keyIdx := (i*97 + 13) % numKeys
			var k [12]byte
			copy(k[:4], "key-")
			binary.BigEndian.PutUint64(k[4:], uint64(keyIdx))
			if i%7 == 0 {
				if err := c.Delete(k[:]); err != nil {
					t.Fatalf("Delete[%d]: %v", i, err)
				}
			} else {
				var v [40]byte
				binary.BigEndian.PutUint64(v[:8], uint64(i))
				binary.BigEndian.PutUint64(v[8:16], uint64(keyIdx))
				if err := c.Put(k[:], v[:]); err != nil {
					t.Fatalf("Put[%d]: %v", i, err)
				}
			}
		}
		if len(c.runFiles) < 150 {
			t.Fatalf("fanIn=%d spilled only %d runs, want >= 150", fanIn, len(c.runFiles))
		}
		w := newInspectingWriter(nil)
		stats, err := c.Load(w)
		if err != nil {
			t.Fatalf("Load(fanIn=%d): %v", fanIn, err)
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close(fanIn=%d): %v", fanIn, err)
		}
		if _, err := os.Stat(workDir); !os.IsNotExist(err) {
			t.Fatalf("workDir %q still exists after Close: err=%v", workDir, err)
		}
		return w, stats, workDir
	}

	singleW, singleStats, _ := runWithFanIn(512)
	multiW, multiStats, _ := runWithFanIn(8)

	if singleStats.Applied != multiStats.Applied ||
		singleStats.AppliedPuts != multiStats.AppliedPuts ||
		singleStats.AppliedDeletes != multiStats.AppliedDeletes {
		t.Fatalf("stats mismatch: single=%+v multi=%+v", singleStats, multiStats)
	}
	if len(singleW.order) != len(multiW.order) {
		t.Fatalf("order len mismatch: single=%d multi=%d", len(singleW.order), len(multiW.order))
	}
	for i := range singleW.order {
		if singleW.order[i] != multiW.order[i] {
			t.Fatalf("order[%d] mismatch: %x vs %x", i, singleW.order[i], multiW.order[i])
		}
	}
	if len(singleW.puts) != len(multiW.puts) || len(singleW.deletes) != len(multiW.deletes) {
		t.Fatalf("result map sizes differ: single=(%d,%d) multi=(%d,%d)",
			len(singleW.puts), len(singleW.deletes), len(multiW.puts), len(multiW.deletes))
	}
	for k, want := range singleW.puts {
		if got, ok := multiW.puts[k]; !ok || !bytes.Equal(got, want) {
			t.Fatalf("put[%x] mismatch: got=%x ok=%v want=%x", k, got, ok, want)
		}
	}
	for k := range singleW.deletes {
		if _, ok := multiW.deletes[k]; !ok {
			t.Fatalf("delete[%x] missing in multi-pass output", k)
		}
	}
}

func BenchmarkCollectorMerge(b *testing.B) {
	const (
		entries     = 80_000
		bufferLimit = 512 << 10
	)
	b.ReportAllocs()
	var peakHeapAlloc uint64
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		c, err := NewCollector(Options{
			TempDir:       b.TempDir(),
			BufferLimit:   bufferLimit,
			MaxMergeFanIn: 16,
		})
		if err != nil {
			b.Fatal(err)
		}
		for j := 0; j < entries; j++ {
			var k [16]byte
			var v [32]byte
			binary.BigEndian.PutUint64(k[:8], uint64((j*2654435761)%entries))
			binary.BigEndian.PutUint64(k[8:], uint64(j))
			binary.BigEndian.PutUint64(v[:8], uint64(j))
			if err := c.PutEncoded(len(k), len(v), func(kd, vd []byte) {
				copy(kd, k[:])
				copy(vd, v[:])
			}); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		_, err = c.Iterate(func(key, value []byte) error {
			return nil
		})
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		if ms.HeapAlloc > peakHeapAlloc {
			peakHeapAlloc = ms.HeapAlloc
		}
		if err := c.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(peakHeapAlloc)/(1024*1024), "peak-heap-MiB")
}
