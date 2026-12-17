package pebbledb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
)

func TestCompactionConcurrencyReservesForegroundCPU(t *testing.T) {
	for _, tc := range []struct {
		procs int
		want  int
	}{
		{procs: -1, want: 1},
		{procs: 0, want: 1},
		{procs: 1, want: 1},
		{procs: 2, want: 1},
		{procs: 3, want: 2},
		{procs: 4, want: 2},
		{procs: 8, want: 4},
	} {
		if got := compactionConcurrency(tc.procs); got != tc.want {
			t.Errorf("compactionConcurrency(%d) = %d, want %d", tc.procs, got, tc.want)
		}
	}
}

func TestCompactionPressureThresholdsReserveRoutineCapacity(t *testing.T) {
	if l0CompactionConcurrency != 10 {
		t.Fatalf("L0 concurrency threshold = %d, want 10", l0CompactionConcurrency)
	}
	if compactionDebtConcurrency != 2<<30 {
		t.Fatalf("debt concurrency threshold = %d, want 2 GiB", compactionDebtConcurrency)
	}
}

func TestDefaultLBaseReducesBulkSyncLevelMultiplier(t *testing.T) {
	opts := DefaultOptions()
	if opts.LBaseMaxBytes != 1024<<20 {
		t.Fatalf("lbase max=%d, want 1 GiB", opts.LBaseMaxBytes)
	}
}

func TestLevelOptionsScaleTargetAndPreserveFilters(t *testing.T) {
	const base = int64(8 << 20)
	levels := levelOptions(base)
	if len(levels) != 7 {
		t.Fatalf("levels = %d, want 7", len(levels))
	}
	for i, level := range levels {
		if want := base << i; level.TargetFileSize != want {
			t.Errorf("level %d target = %d, want %d", i, level.TargetFileSize, want)
		}
		if i < len(levels)-1 && level.FilterPolicy == nil {
			t.Errorf("level %d lost Bloom filter", i)
		}
	}
	if levels[len(levels)-1].FilterPolicy != nil {
		t.Fatal("last level unexpectedly has a Bloom filter")
	}
	for i := 0; i < 5; i++ {
		if levels[i].Compression != pebble.NoCompression {
			t.Fatalf("level %d compression = %v, want none", i, levels[i].Compression)
		}
	}
	for i := 5; i < len(levels); i++ {
		if levels[i].Compression != pebble.ZstdCompression {
			t.Fatalf("level %d compression = %v, want zstd", i, levels[i].Compression)
		}
	}
	histLevels := levelOptionsWithMinZstdLevel(base, 6)
	for i := 0; i < 6; i++ {
		if histLevels[i].Compression != pebble.NoCompression {
			t.Fatalf("history level %d compression = %v, want none", i, histLevels[i].Compression)
		}
	}
	if histLevels[6].Compression != pebble.ZstdCompression {
		t.Fatalf("history level 6 compression = %v, want zstd", histLevels[6].Compression)
	}
}

func TestL4ToL6ZstdCompressionRoundTrip(t *testing.T) {
	opts := DefaultOptions()
	opts.DisableAutomaticCompactions = true
	db, err := New(t.TempDir(), 16, 32, "zstd-l6/", false, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Write realistic state-like keys/values across two waves so L6 writes new SSTs.
	const count = 2000
	val := make([]byte, 256)
	for i := range val {
		val[i] = byte(i % 19)
	}
	for wave := 0; wave < 2; wave++ {
		batch := db.NewBatch()
		for i := 0; i < count; i++ {
			k := []byte{
				's', '-',
				byte(i >> 8), byte(i),
				0, 0, 0, 0, 0, 0, 0, 1,
				byte(i >> 4), byte(i),
			}
			v := append([]byte(nil), val...)
			v[0] = byte(wave)
			v[1] = byte(i)
			if err := batch.Put(k, v); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Write(); err != nil {
			t.Fatal(err)
		}
		if err := db.db.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := db.db.Compact([]byte("s-"), []byte("s.\xff"), false); err != nil {
			t.Fatal(err)
		}
	}

	tables, err := db.db.SSTables(pebble.WithProperties())
	if err != nil {
		t.Fatal(err)
	}
	if len(tables[6]) == 0 {
		t.Fatal("expected compacted L6 SSTables")
	}
	var totalBytes uint64
	for _, tbl := range tables[6] {
		if tbl.Properties.CompressionName != "ZSTD" {
			t.Fatalf("L6 SSTable compression = %q, want ZSTD", tbl.Properties.CompressionName)
		}
		totalBytes += tbl.Size
	}
	if totalBytes >= count*256/2 {
		t.Fatalf("L6 ZSTD size = %d B, expected strong compression below %d B", totalBytes, count*256/2)
	}

	// Verify exact roundtrip after compaction.
	for i := 0; i < count; i += 17 {
		k := []byte{
			's', '-',
			byte(i >> 8), byte(i),
			0, 0, 0, 0, 0, 0, 0, 1,
			byte(i >> 4), byte(i),
		}
		got, err := db.Get(k)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if len(got) != len(val) || got[0] != 1 || got[1] != byte(i) {
			t.Fatalf("Get(%d) value mismatch: len=%d head=%x", i, len(got), got[:2])
		}
	}
}

func readPebbleOptionsFile(t *testing.T, dir string) string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "OPTIONS-*"))
	if err != nil {
		t.Fatalf("glob OPTIONS-*: %v", err)
	}
	if len(matches) == 0 {
		t.Fatalf("no OPTIONS-* file in %s", dir)
	}
	raw, err := os.ReadFile(matches[len(matches)-1])
	if err != nil {
		t.Fatalf("read %s: %v", matches[len(matches)-1], err)
	}
	return string(raw)
}

func TestL0CompactionFileThresholdDefaultOverrideAndValidation(t *testing.T) {
	if got := DefaultOptions().L0CompactionFileThreshold; got != 128 {
		t.Fatalf("DefaultOptions().L0CompactionFileThreshold = %d, want 128", got)
	}

	// Zero value backfills to DefaultOptions().L0CompactionFileThreshold (128).
	defaultDir := t.TempDir()
	db, err := New(defaultDir, 16, 32, "l0-files-default/", false, Options{})
	if err != nil {
		t.Fatalf("New with zero options: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close default db: %v", err)
	}
	if optsText := readPebbleOptionsFile(t, defaultDir); !strings.Contains(optsText, "l0_compaction_file_threshold=128") {
		t.Fatalf("OPTIONS file missing l0_compaction_file_threshold=128:\n%s", optsText)
	}

	// Explicit positive override is propagated to Pebble.
	customDir := t.TempDir()
	customOpts := DefaultOptions()
	customOpts.L0CompactionFileThreshold = 256
	dbCustom, err := New(customDir, 16, 32, "l0-files-custom/", false, customOpts)
	if err != nil {
		t.Fatalf("New with custom L0CompactionFileThreshold: %v", err)
	}
	if err := dbCustom.Close(); err != nil {
		t.Fatalf("Close custom db: %v", err)
	}
	if optsText := readPebbleOptionsFile(t, customDir); !strings.Contains(optsText, "l0_compaction_file_threshold=256") {
		t.Fatalf("OPTIONS file missing l0_compaction_file_threshold=256:\n%s", optsText)
	}

	// Negative threshold is rejected cleanly.
	negOpts := DefaultOptions()
	negOpts.L0CompactionFileThreshold = -1
	if negDB, err := New(t.TempDir(), 16, 32, "l0-files-neg/", false, negOpts); err == nil {
		_ = negDB.Close()
		t.Fatal("expected error for negative L0CompactionFileThreshold")
	}
}
