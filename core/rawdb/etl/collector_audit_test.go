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
// writer.Put is first invoked, while staying retryable if mergeRuns is interrupted
// after emission has already begun.
func TestCollectorReleasesBuffersBeforeMergeAndRetriesOnInterrupt(t *testing.T) {
	c, err := NewCollector(Options{
		TempDir:       t.TempDir(),
		BufferLimit:   9216,
		MaxMergeFanIn: 4,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	defer c.Close()

	// Use >1024 entries with >= 128 rows per spilled run and final buffer so both
	// sortOrderBuf and radix sortScratchBuf are allocated before LoadInterruptible,
	// and mergeRuns hits its merged&1023==0 interrupt check AFTER writer.Put fires.
	const total = 1600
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
	if len(c.runFiles) < 8 {
		t.Fatalf("expected spilled runs >= 8, got %d", len(c.runFiles))
	}
	if c.arena == nil || c.sortOrderBuf == nil || c.sortScratchBuf == nil {
		t.Fatalf("expected arena and radix sort buffers allocated before Load: arena=%v order=%v scratch=%v",
			c.arena != nil, c.sortOrderBuf != nil, c.sortScratchBuf != nil)
	}

	// First attempt: interrupt ONLY AFTER writer.Put has fired inside mergeRuns,
	// proving row storage, sort workspace, and arena were already released before emission and
	// that an interrupted final merge remains retryable.
	interruptNow := false
	w1 := newInspectingWriter(func() {
		if c.rows.hasRetained() || c.sortOrderBuf != nil || c.sortScratchBuf != nil || c.arena != nil {
			t.Errorf("collection buffers still retained during mergeRuns: rows=%v order=%v scratch=%v arena=%v",
				c.rows.hasRetained(), c.sortOrderBuf != nil, c.sortScratchBuf != nil, c.arena != nil)
		}
		interruptNow = true
	})
	_, err = c.LoadInterruptible(w1, func() bool {
		return interruptNow
	})
	if !errors.Is(err, ErrLoadInterrupted) {
		t.Fatalf("first LoadInterruptible err = %v, want ErrLoadInterrupted", err)
	}
	if !w1.firstSeen {
		t.Fatal("first LoadInterruptible interrupted before mergeRuns invoked writer.Put")
	}
	if c.rows.hasRetained() || c.sortOrderBuf != nil || c.sortScratchBuf != nil || c.arena != nil {
		t.Fatalf("buffers not released after final spill: rows=%v order=%v scratch=%v arena=%v",
			c.rows.hasRetained(), c.sortOrderBuf != nil, c.sortScratchBuf != nil, c.arena != nil)
	}

	// Retry LoadInterruptible to completion without interruption.
	var checkedOnRetry bool
	w2 := newInspectingWriter(func() {
		checkedOnRetry = true
		if c.rows.hasRetained() || c.sortOrderBuf != nil || c.sortScratchBuf != nil || c.arena != nil {
			t.Errorf("collection buffers retained on retry: rows=%v order=%v scratch=%v arena=%v",
				c.rows.hasRetained(), c.sortOrderBuf != nil, c.sortScratchBuf != nil, c.arena != nil)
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

// TestCollectorInterruptedIntermediateMergeAppendNoDataLoss covers the STORAGE-07
// regression where an interrupted intermediate merge reduces len(c.runFiles) and
// a subsequent Put spills a new run file: monotonic spill run numbering must
// prevent overwriting an existing unmerged run file.
func TestCollectorInterruptedIntermediateMergeAppendNoDataLoss(t *testing.T) {
	c, err := NewCollector(Options{
		TempDir:       t.TempDir(),
		BufferLimit:   1,
		MaxMergeFanIn: 2,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	defer c.Close()

	want := map[string]string{
		"A": "val-A",
		"B": "val-B",
		"C": "val-C",
		"D": "val-D",
	}
	for _, k := range []string{"A", "B", "C"} {
		if err := c.Put([]byte(k), []byte(want[k])); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	if len(c.runFiles) != 3 {
		t.Fatalf("spilled run count before merge = %d, want 3", len(c.runFiles))
	}

	// Interrupt immediately after the first intermediate merge reduces 3 runs
	// (run-000000, run-000001, run-000002) to 2 runs (run-000002, merge-000001).
	w1 := newInspectingWriter(nil)
	_, err = c.LoadInterruptible(w1, func() bool {
		return len(c.runFiles) == 2
	})
	if !errors.Is(err, ErrLoadInterrupted) {
		t.Fatalf("LoadInterruptible err = %v, want ErrLoadInterrupted", err)
	}
	if len(c.runFiles) != 2 {
		t.Fatalf("run count after interrupted intermediate merge = %d, want 2", len(c.runFiles))
	}

	// Append D after interruption; its spill must NOT overwrite run-000002.dat.
	if err := c.Put([]byte("D"), []byte(want["D"])); err != nil {
		t.Fatalf("Put(D) after interrupted merge: %v", err)
	}
	if len(c.runFiles) != 3 {
		t.Fatalf("run count after appending D = %d, want 3", len(c.runFiles))
	}
	seenPaths := make(map[string]struct{}, len(c.runFiles))
	for _, p := range c.runFiles {
		if _, dup := seenPaths[p]; dup {
			t.Fatalf("duplicate run file path %q in %v", p, c.runFiles)
		}
		seenPaths[p] = struct{}{}
	}

	w2 := newInspectingWriter(nil)
	stats, err := c.LoadInterruptible(w2, nil)
	if err != nil {
		t.Fatalf("retry LoadInterruptible: %v", err)
	}
	if stats.Applied != 4 || len(w2.puts) != 4 {
		t.Fatalf("applied=%d puts=%d, want 4 (%v)", stats.Applied, len(w2.puts), w2.puts)
	}
	wantOrder := []string{"A", "B", "C", "D"}
	if len(w2.order) != len(wantOrder) {
		t.Fatalf("order=%v, want %v", w2.order, wantOrder)
	}
	for i, k := range wantOrder {
		if w2.order[i] != k {
			t.Fatalf("order[%d]=%q, want %q", i, w2.order[i], k)
		}
		if got := string(w2.puts[k]); got != want[k] {
			t.Fatalf("key %q = %q, want %q", k, got, want[k])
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
		bufferLimit = 64 << 10
		fanIn       = 8
	)
	b.ReportAllocs()
	var peakLiveHeapDelta uint64
	var spilledRuns int
	var mergeSamples uint64
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		var inMerge bool
		var baselineHeap uint64
		var checkpointCount uint64
		sampleHeap := func() {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			if ms.HeapAlloc > baselineHeap {
				if delta := ms.HeapAlloc - baselineHeap; delta > peakLiveHeapDelta {
					peakLiveHeapDelta = delta
				}
			}
		}
		c, err := NewCollector(Options{
			TempDir:       b.TempDir(),
			BufferLimit:   bufferLimit,
			MaxMergeFanIn: fanIn,
			// Sample HeapAlloc across intermediate multipass merge chunks as
			// well as the final merge pass, avoiding sampling only post-merge.
			Checkpoint: func(uint64) error {
				if !inMerge {
					return nil
				}
				checkpointCount++
				if checkpointCount == 1 || checkpointCount%128 == 0 {
					mergeSamples++
					sampleHeap()
				}
				return nil
			},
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
		spilledRuns = c.Stats().SpilledRuns
		if spilledRuns <= fanIn {
			b.Fatalf("expected multipass merge (spilledRuns > %d), got %d", fanIn, spilledRuns)
		}
		runtime.GC()
		var baseMS runtime.MemStats
		runtime.ReadMemStats(&baseMS)
		baselineHeap = baseMS.HeapAlloc
		inMerge = true
		emitted := 0
		b.StartTimer()
		_, err = c.Iterate(func(key, value []byte) error {
			emitted++
			if emitted == 1 || emitted == entries/2 {
				mergeSamples++
				sampleHeap()
			}
			return nil
		})
		b.StopTimer()
		inMerge = false
		if err != nil {
			b.Fatal(err)
		}
		if checkpointCount == 0 {
			b.Fatal("expected intermediate merge checkpoints to execute")
		}
		if err := c.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(spilledRuns), "spilled-runs/op")
	b.ReportMetric(float64(mergeSamples)/float64(b.N), "heap-samples/op")
	b.ReportMetric(float64(peakLiveHeapDelta)/(1024*1024), "peak-merge-heap-delta-MiB")
}
