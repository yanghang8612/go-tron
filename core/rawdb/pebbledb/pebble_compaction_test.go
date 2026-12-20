package pebbledb

import (
	"context"
	"errors"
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
		if levels[i].BlockSize != defaultZstdLevelBlockBytes {
			t.Fatalf("level %d block size = %d, want %d", i, levels[i].BlockSize, defaultZstdLevelBlockBytes)
		}
		if levels[i].IndexBlockSize != defaultZstdLevelBlockBytes {
			t.Fatalf("level %d index block size = %d, want %d", i, levels[i].IndexBlockSize, defaultZstdLevelBlockBytes)
		}
	}
	if levels[5].ZstdBetterCompression {
		t.Fatal("level 5 unexpectedly enabled ZstdBetterCompression")
	}
	if !levels[6].ZstdBetterCompression {
		t.Fatal("level 6 expected ZstdBetterCompression")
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
	if histLevels[6].BlockSize != defaultZstdLevelBlockBytes || !histLevels[6].ZstdBetterCompression {
		t.Fatalf("history level 6 = (block=%d, better=%v), want (%d, true)", histLevels[6].BlockSize, histLevels[6].ZstdBetterCompression, defaultZstdLevelBlockBytes)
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

func TestInspectAndCompactLegacySnappyL6SSTs(t *testing.T) {
	dir := t.TempDir()

	// Seed a DB with legacy Snappy + 4 KiB L6 SSTables directly via raw Pebble.
	legacyLevels := make([]pebble.LevelOptions, 7)
	for i := range legacyLevels {
		legacyLevels[i].Compression = pebble.SnappyCompression
		legacyLevels[i].BlockSize = 4096
		legacyLevels[i].IndexBlockSize = 4096
	}
	rawDB, err := pebble.Open(dir, &pebble.Options{
		Comparer:                    exactPointComparer,
		Levels:                      legacyLevels,
		DisableAutomaticCompactions: true,
	})
	if err != nil {
		t.Fatalf("open legacy snappy pebble: %v", err)
	}
	const count = 4000
	val := make([]byte, 256)
	for i := range val {
		val[i] = byte((i*7 + 3) % 23)
	}
	batch := rawDB.NewBatch()
	for i := 0; i < count; i++ {
		k := []byte{
			'k', 'v', '3', '-',
			byte(i >> 8), byte(i),
			0, 0, 0, 0, 0, 0, 0, 1,
			byte(i >> 4), byte(i),
		}
		v := append([]byte(nil), val...)
		v[0] = byte(i >> 8)
		v[1] = byte(i)
		if err := batch.Set(k, v, pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	if err := rawDB.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := rawDB.Compact([]byte("kv3-"), []byte("kv3.\xff"), false); err != nil {
		t.Fatal(err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Open with gtron's new 16 KiB ZstdBetter L6 options and inspect.
	opts := DefaultOptions()
	opts.DisableAutomaticCompactions = true
	opts.MaxConcurrentCompactions = 1
	db, err := New(dir, 16, 32, "compact-legacy-l6/", false, opts)
	if err != nil {
		t.Fatalf("open gtron pebbledb: %v", err)
	}
	defer db.Close()

	// OPTIONS file must remain rollback-safe ("compression=ZSTD", never a custom enum string).
	optsText := readPebbleOptionsFile(t, dir)
	if !strings.Contains(optsText, "compression=ZSTD") || !strings.Contains(optsText, "block_size=16384") {
		t.Fatalf("OPTIONS file missing expected ZSTD / 16384 settings:\n%s", optsText)
	}

	before, err := db.InspectSSTCompression(DefaultSmallBlockCutoffBytes)
	if err != nil {
		t.Fatalf("InspectSSTCompression before: %v", err)
	}
	if before.L6NonZstdFiles == 0 {
		t.Fatalf("expected legacy Snappy L6 SSTables before compaction, got %+v", before)
	}

	dry, err := db.CompactLegacyL6SSTs(context.Background(), LegacyL6CompactOptions{
		IncludeSmallBlocks: true,
		DryRun:             true,
	})
	if err != nil {
		t.Fatalf("dry-run CompactLegacyL6SSTs: %v", err)
	}
	if dry.TargetFiles != before.L6NonZstdFiles || dry.RangesCompacted != 0 {
		t.Fatalf("unexpected dry-run result: %+v", dry)
	}

	res, err := db.CompactLegacyL6SSTs(context.Background(), LegacyL6CompactOptions{
		IncludeSmallBlocks: true,
	})
	if err != nil {
		t.Fatalf("CompactLegacyL6SSTs: %v", err)
	}
	if res.RangesCompacted == 0 || res.AfterL6Bytes >= res.BeforeL6Bytes {
		t.Fatalf("expected L6 shrink after recompression: %+v", res)
	}

	after, err := db.InspectSSTCompression(DefaultSmallBlockCutoffBytes)
	if err != nil {
		t.Fatalf("InspectSSTCompression after: %v", err)
	}
	if after.L6NonZstdFiles != 0 || after.L6SmallBlockFiles != 0 {
		t.Fatalf("expected 0 legacy/small-block L6 SSTs after compaction, got %+v", after)
	}

	// Second run must be a no-op (already upgraded 16 KiB ZSTD SSTs left untouched).
	noop, err := db.CompactLegacyL6SSTs(context.Background(), LegacyL6CompactOptions{
		IncludeSmallBlocks: true,
	})
	if err != nil {
		t.Fatalf("second CompactLegacyL6SSTs: %v", err)
	}
	if noop.TargetFiles != 0 || noop.RangesCompacted != 0 {
		t.Fatalf("expected second pass to be a no-op, got %+v", noop)
	}

	// Verify exact roundtrip of all keys.
	for i := 0; i < count; i += 23 {
		k := []byte{
			'k', 'v', '3', '-',
			byte(i >> 8), byte(i),
			0, 0, 0, 0, 0, 0, 0, 1,
			byte(i >> 4), byte(i),
		}
		got, err := db.Get(k)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if len(got) != len(val) || got[0] != byte(i>>8) || got[1] != byte(i) {
			t.Fatalf("Get(%d) mismatch: len=%d head=%x", i, len(got), got[:2])
		}
	}
}

func TestCompressionAPIsRespectCloseLifecycleAndErrorIfNotExists(t *testing.T) {
	// ErrorIfNotExists must refuse to create an absent writable DB.
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	opts := DefaultOptions()
	opts.DisableAutomaticCompactions = true
	opts.ErrorIfNotExists = true
	if db, err := New(missingDir, 16, 32, "missing-db/", false, opts); err == nil {
		_ = db.Close()
		t.Fatal("expected error opening absent DB with ErrorIfNotExists=true")
	}

	// Closed DB must return pebble.ErrClosed cleanly without touching released read-state.
	dir := t.TempDir()
	opts.ErrorIfNotExists = false
	db, err := New(dir, 16, 32, "closed-lifecycle/", false, opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	if _, err := db.InspectSSTCompression(DefaultSmallBlockCutoffBytes); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("InspectSSTCompression on closed DB err = %v, want pebble.ErrClosed", err)
	}
	if _, err := db.CompactLegacyL6SSTs(context.Background(), LegacyL6CompactOptions{}); !errors.Is(err, pebble.ErrClosed) {
		t.Fatalf("CompactLegacyL6SSTs on closed DB err = %v, want pebble.ErrClosed", err)
	}
}

func TestBlockSizeUserPropertyPreventsSmallBlockRewriteLoop(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.DisableAutomaticCompactions = true
	opts.MaxConcurrentCompactions = 1
	db, err := New(dir, 16, 32, "block-size-prop/", false, opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// Two keys with 16,363 B + 1 B values flush across two data blocks whose
	// average raw KV size (8,191 B) is below DefaultSmallBlockCutoffBytes (8,192 B),
	// yet the SST was genuinely written with 16 KiB BlockSize.
	bigVal := make([]byte, 16363)
	for i := range bigVal {
		bigVal[i] = byte(i%251 + 1)
	}
	batch := db.NewBatch()
	if err := batch.Put([]byte("a"), bigVal); err != nil {
		t.Fatal(err)
	}
	if err := batch.Put([]byte("b"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Compact([]byte("a"), []byte("z"), false); err != nil {
		t.Fatal(err)
	}
	// Rewrite at L6 so the SST is genuinely produced with L6's 16 KiB ZSTD writer
	// (single-file L0->L6 Compact uses a metadata-only move compaction).
	if err := db.db.RewriteBottomLevel([]byte("a"), []byte("z")); err != nil {
		t.Fatalf("RewriteBottomLevel: %v", err)
	}

	levels, err := db.db.SSTables(pebble.WithProperties())
	if err != nil {
		t.Fatal(err)
	}
	if len(levels[6]) != 1 {
		t.Fatalf("expected 1 L6 SST, got %d", len(levels[6]))
	}
	props := levels[6][0].Properties
	if got := props.UserProperties[sstUserPropBlockSize]; got != "16384" {
		t.Fatalf("SST property %s = %q, want 16384", sstUserPropBlockSize, got)
	}
	if props.NumDataBlocks != 2 {
		t.Fatalf("expected 2 data blocks to exercise avg-raw edge case, got %d", props.NumDataBlocks)
	}
	if avg := (props.RawKeySize + props.RawValueSize) / props.NumDataBlocks; avg >= DefaultSmallBlockCutoffBytes {
		t.Fatalf("expected avg raw bytes < %d to exercise property override, got %d", DefaultSmallBlockCutoffBytes, avg)
	}

	report, err := db.InspectSSTCompression(DefaultSmallBlockCutoffBytes)
	if err != nil {
		t.Fatalf("InspectSSTCompression: %v", err)
	}
	if report.L6SmallBlockFiles != 0 {
		t.Fatalf("16 KiB SST with gtron.block_size=16384 misclassified as small-block: %+v", report)
	}
	res, err := db.CompactLegacyL6SSTs(context.Background(), LegacyL6CompactOptions{IncludeSmallBlocks: true})
	if err != nil {
		t.Fatalf("CompactLegacyL6SSTs: %v", err)
	}
	if res.TargetFiles != 0 || res.RangesCompacted != 0 {
		t.Fatalf("expected 0 rewrites for 16 KiB ZSTD SST, got %+v", res)
	}
}

func TestRewriteBottomLevelRangeRespectsExclusiveSentinelEndpoint(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.DisableAutomaticCompactions = true
	opts.MaxConcurrentCompactions = 1
	db, err := New(dir, 16, 32, "exclusive-end/", false, opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// Create two adjacent L6 tables: first ends with exclusive range-delete [a, m),
	// second starts at point key m ([m, z]).
	if err := db.db.DeleteRange([]byte("a"), []byte("m"), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Compact([]byte("a"), []byte("l"), false); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Set([]byte("m"), []byte("val-m"), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Set([]byte("z"), []byte("val-z"), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.db.Compact([]byte("m"), []byte("z"), false); err != nil {
		t.Fatal(err)
	}

	before, err := db.db.SSTables()
	if err != nil {
		t.Fatal(err)
	}
	if len(before[6]) != 2 {
		t.Fatalf("expected 2 adjacent L6 SSTs, got %d", len(before[6]))
	}
	if !before[6][0].Largest.IsExclusiveSentinel() || string(before[6][0].Largest.UserKey) != "m" {
		t.Fatalf("expected first L6 SST largest to be exclusive sentinel 'm', got %v", before[6][0].Largest)
	}
	secondFileNumBefore := before[6][1].FileNum

	// Exclusive rewrite of [a, m) must NOT touch the adjacent [m, z] table.
	if err := db.db.RewriteBottomLevelRange([]byte("a"), []byte("m"), true); err != nil {
		t.Fatalf("RewriteBottomLevelRange: %v", err)
	}
	after, err := db.db.SSTables()
	if err != nil {
		t.Fatal(err)
	}
	foundSecondUnchanged := false
	for _, tbl := range after[6] {
		if tbl.FileNum == secondFileNumBefore {
			foundSecondUnchanged = true
		}
	}
	if !foundSecondUnchanged {
		t.Fatalf("exclusive rewrite [a, m) unexpectedly rewrote adjacent [m, z] table %s", secondFileNumBefore)
	}
}
