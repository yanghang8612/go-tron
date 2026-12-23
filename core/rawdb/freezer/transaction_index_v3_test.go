package freezer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"
)

func buildOrderedV3TestEntries(count int, startBlock, span uint64, maxOrd uint64, salt byte) []TransactionIndexEntry {
	entries := make([]TransactionIndexEntry, count)
	var seed [32]byte
	seed[0] = salt
	for i := range entries {
		binary.BigEndian.PutUint64(seed[1:9], uint64(i))
		h := sha256.Sum256(seed[:])
		block := startBlock + (uint64(i)*37)%span
		ord := uint64(i) % maxOrd
		entries[i] = TransactionIndexEntry{
			Hash:     h,
			Location: transactionLocationMarker | (block << transactionLocationOrdinalBits) | ord,
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		return string(entries[i].Hash[:]) < string(entries[j].Hash[:])
	})
	return entries
}

func TestTransactionIndexV3BitPackEdgesAndFallback(t *testing.T) {
	// Test bit-pack widths 0, 1..56, and 57..63 across unaligned bit offsets.
	for _, width := range []uint32{0, 1, 7, 8, 13, 16, 29, 40, 48, 56, 57, 63} {
		const rows = 17
		mask := ^uint64(0)
		if width < 64 {
			mask = (uint64(1) << width) - 1
		}
		byteLen, ok := bitPackedBytes(rows, width)
		if !ok {
			t.Fatalf("bitPackedBytes(%d, %d) overflowed", rows, width)
		}
		buf := make([]byte, byteLen)
		want := make([]uint64, rows)
		for i := range want {
			if width == 0 {
				want[i] = 0
				continue
			}
			v := (uint64(i)*0x9e3779b97f4a7c15 ^ 0x55aa55aa55aa55aa) & mask
			if i == rows-1 {
				v = mask
			}
			want[i] = v
			writeBitPackedUint64(buf, uint64(i)*uint64(width), width, v)
		}
		if !checkTrailingZeroBits(buf, rows*uint64(width)) {
			t.Fatalf("width=%d unexpected non-zero trailing bits", width)
		}
		for i, w := range want {
			if got := readBitPackedUint64(buf, uint64(i)*uint64(width), width); got != w {
				t.Fatalf("width=%d row=%d got=%#x want=%#x", width, i, got, w)
			}
		}
		if rem := (rows * uint64(width)) & 7; rem != 0 {
			bad := append([]byte(nil), buf...)
			bad[len(bad)-1] |= 1
			if checkTrailingZeroBits(bad, rows*uint64(width)) {
				t.Fatalf("width=%d accepted non-zero padding bit", width)
			}
		}
	}

	// Test max packed 63-bit location (47-bit relBlock + 16-bit ord) and raw 64-bit fallback.
	for _, useRaw := range []bool{false, true} {
		dir := t.TempDir()
		path := filepath.Join(dir, "edge.gtxi")
		start := uint64(100)
		end := start + (uint64(1) << 46) + 10
		var entries [3]TransactionIndexEntry
		for i := range entries {
			entries[i].Hash[0] = 0x2a
			entries[i].Hash[7] = byte(i + 1)
		}
		if useRaw {
			entries[0].Location = start + 1
			entries[1].Location = transactionLocationMarker | ((start + 5) << transactionLocationOrdinalBits) | 9
			entries[2].Location = transactionLocationMarker | ((end - 1) << transactionLocationOrdinalBits) | 65535
		} else {
			entries[0].Location = transactionLocationMarker | (start << transactionLocationOrdinalBits) | 0
			entries[1].Location = transactionLocationMarker | ((start + 123456) << transactionLocationOrdinalBits) | 512
			entries[2].Location = transactionLocationMarker | ((end - 1) << transactionLocationOrdinalBits) | 65535
		}
		res, err := buildTransactionIndexRunWithVersion(path, TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate:    transactionIndexTestIterator(entries[:]),
		}, transactionIndexVersionV3)
		if err != nil {
			t.Fatalf("raw=%t build: %v", useRaw, err)
		}
		run, err := OpenTransactionIndexRun(path)
		if err != nil {
			t.Fatalf("raw=%t open: %v", useRaw, err)
		}
		wantEntries := (uint64(1) << run.prefixBits) + 1
		if run.Version() != transactionIndexVersionV3 || run.dirEntries != wantEntries || run.dirOffset != uint64(transactionIndexHeaderSize) {
			run.Close()
			t.Fatalf("raw=%t unexpected version=%d dirEntries=%d dirOffset=%d", useRaw, run.Version(), run.dirEntries, run.dirOffset)
		}
		_, _, rows, blockBits, ordBits, err := run.readEncodedV3Bucket(0x2a)
		if err != nil || rows != 3 {
			run.Close()
			t.Fatalf("raw=%t readEncodedV3Bucket rows=%d err=%v", useRaw, rows, err)
		}
		if useRaw && (ordBits != transactionIndexV3RawLocationOrdBits || blockBits != 0) {
			run.Close()
			t.Fatalf("raw fallback got (%d,%d), want (0,31)", blockBits, ordBits)
		}
		if !useRaw && (blockBits != 47 || ordBits != 16) {
			run.Close()
			t.Fatalf("max packed got (%d,%d), want (47,16)", blockBits, ordBits)
		}
		if err := run.Verify(); err != nil {
			run.Close()
			t.Fatalf("raw=%t verify: %v", useRaw, err)
		}
		for _, e := range entries {
			got, err := run.Candidates(e.Hash)
			if err != nil || !reflect.DeepEqual(got, []uint64{e.Location}) {
				run.Close()
				t.Fatalf("raw=%t lookup=%v err=%v, want [%d]", useRaw, got, err, e.Location)
			}
		}

		// Corrupt last payload byte and verify CRC32 rejection.
		off := run.bucketOffset(0x2a)
		run.Close()
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		if _, err := f.ReadAt(b[:], int64(res.FileBytes-1)); err != nil {
			f.Close()
			t.Fatal(err)
		}
		b[0] ^= 0xff
		if _, err := f.WriteAt(b[:], int64(res.FileBytes-1)); err != nil {
			f.Close()
			t.Fatal(err)
		}
		f.Close()
		badRun, err := OpenTransactionIndexRun(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := badRun.Candidates(entries[0].Hash); err == nil {
			badRun.Close()
			t.Fatalf("raw=%t accepted corrupted bucket payload at offset %d", useRaw, off)
		}
		badRun.Close()
	}
}

func TestTransactionIndexV2CompatibilityAndMixedMerges(t *testing.T) {
	dir := t.TempDir()
	entriesA := buildOrderedV3TestEntries(10_000, 0, 8_192, 1024, 1)
	entriesB := buildOrderedV3TestEntries(10_000, 8_192, 8_192, 1024, 2)
	entriesC := buildOrderedV3TestEntries(10_000, 16_384, 8_192, 1024, 3)
	entriesD := buildOrderedV3TestEntries(10_000, 24_576, 8_192, 1024, 4)

	runsSpec := []struct {
		start, end uint64
		version    uint32
		entries    []TransactionIndexEntry
	}{
		{0, 8_192, transactionIndexVersionV2, entriesA},
		{8_192, 16_384, transactionIndexVersionV2, entriesB},
		{16_384, 24_576, transactionIndexVersionV2, entriesC},
		{24_576, 32_768, transactionIndexVersionV3, entriesD},
	}
	for _, spec := range runsSpec {
		res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, spec.start, spec.end), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: spec.start,
			EndBlock:   spec.end,
			Iterate:    transactionIndexTestIterator(spec.entries),
		}, spec.version)
		if err != nil {
			t.Fatalf("build v%d [%d,%d): %v", spec.version, spec.start, spec.end, err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatal(err)
		}
	}

	// Verify V2 reader + on-demand directory metadata before merges.
	beforeStore, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if beforeStore.runs[0].Version() != transactionIndexVersionV2 || beforeStore.runs[0].dirEntries != (uint64(1)<<beforeStore.runs[0].prefixBits)+1 {
		beforeStore.Close()
		t.Fatalf("run0 version=%d dirEntries=%d", beforeStore.runs[0].Version(), beforeStore.runs[0].dirEntries)
	}
	if beforeStore.runs[3].Version() != transactionIndexVersionV3 {
		beforeStore.Close()
		t.Fatalf("run3 version=%d, want 3", beforeStore.runs[3].Version())
	}
	beforeStore.Close()

	// Merge 1: V2+V3 (rightmost pair C+D) -> V4, prefixBits scales 8 -> 9 (20k rows).
	// Merge 2: V2+V2 (pair A+B) -> V4, prefixBits scales 8 -> 9 (20k rows).
	// Merge 3: V4+V4 -> V4, prefixBits scales 9 -> 10 (40k rows).
	merges := 0
	for {
		_, _, merged, err := CompactTransactionIndexTail(dir)
		if err != nil {
			t.Fatalf("merge %d: %v", merges, err)
		}
		if !merged {
			break
		}
		merges++
	}
	if merges != 3 {
		t.Fatalf("merges=%d, want 3", merges)
	}

	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if len(store.runs) != 1 || store.runs[0].Version() != transactionIndexVersion {
		t.Fatalf("final runs=%d version=%d, want 1/%d", len(store.runs), store.runs[0].Version(), transactionIndexVersion)
	}
	if got := store.runs[0].PrefixBits(); got != 10 {
		t.Fatalf("scaled prefixBits=%d, want 10 for 40k rows", got)
	}
	if err := store.runs[0].Verify(); err != nil {
		t.Fatal(err)
	}
	for _, batch := range [][]TransactionIndexEntry{entriesA, entriesB, entriesC, entriesD} {
		for i := 0; i < len(batch); i += 13 {
			got, err := store.Candidates(batch[i].Hash)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, loc := range got {
				if loc == batch[i].Location {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("missing location %d in candidates %v", batch[i].Location, got)
			}
		}
	}
}

func TestTransactionIndexV3SizeAndLookupBenchmark(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rows       int
		spanBlocks uint64
		startBlock uint64
	}{
		{name: "leaf_8k_200k", rows: 200_000, spanBlocks: 8_192, startBlock: 80_000_000},
		{name: "merged_65k_500k", rows: 500_000, spanBlocks: 65_536, startBlock: 80_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := buildOrderedV3TestEntries(tc.rows, tc.startBlock, tc.spanBlocks, 1024, byte(tc.spanBlocks))
			prefixBits := AdaptiveTransactionIndexPrefixBits(uint64(tc.rows), transactionIndexDefaultPrefixBits)
			dir := t.TempDir()

			v2Path := filepath.Join(dir, "v2.gtxi")
			v3Path := filepath.Join(dir, "v3.gtxi")
			v2Res, err := buildTransactionIndexRunWithVersion(v2Path, TransactionIndexBuildOptions{
				PrefixBits: prefixBits,
				StartBlock: tc.startBlock,
				EndBlock:   tc.startBlock + tc.spanBlocks,
				Iterate:    transactionIndexTestIterator(entries),
			}, transactionIndexVersionV2)
			if err != nil {
				t.Fatal(err)
			}
			v3Res, err := buildTransactionIndexRunWithVersion(v3Path, TransactionIndexBuildOptions{
				PrefixBits: prefixBits,
				StartBlock: tc.startBlock,
				EndBlock:   tc.startBlock + tc.spanBlocks,
				Iterate:    transactionIndexTestIterator(entries),
			}, transactionIndexVersionV3)
			if err != nil {
				t.Fatal(err)
			}

			r2, err := OpenTransactionIndexRun(v2Path)
			if err != nil {
				t.Fatal(err)
			}
			defer r2.Close()
			r3, err := OpenTransactionIndexRun(v3Path)
			if err != nil {
				t.Fatal(err)
			}
			defer r3.Close()

			const sampleCount = 2000
			step := tc.rows / sampleCount
			queries := make([]TransactionIndexEntry, 0, sampleCount)
			for i := 0; i < tc.rows; i += step {
				queries = append(queries, entries[i])
			}

			var v2Dur, v3Dur time.Duration
			for _, q := range queries {
				t0 := time.Now()
				got2, err := r2.Candidates(q.Hash)
				v2Dur += time.Since(t0)
				if err != nil {
					t.Fatal(err)
				}
				t1 := time.Now()
				got3, err := r3.Candidates(q.Hash)
				v3Dur += time.Since(t1)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got2, got3) {
					t.Fatalf("candidates mismatch V2=%v V3=%v", got2, got3)
				}
			}

			v2BPR := float64(v2Res.FileBytes) / float64(tc.rows)
			v3BPR := float64(v3Res.FileBytes) / float64(tc.rows)
			savedPct := 100 * float64(v2Res.FileBytes-v3Res.FileBytes) / float64(v2Res.FileBytes)
			t.Logf("[%s prefix=%d] V2=%d B (%.2f B/row, %v/lookup), V3=%d B (%.2f B/row, %v/lookup), saved=-%.2f%%",
				tc.name, prefixBits, v2Res.FileBytes, v2BPR, v2Dur/time.Duration(len(queries)),
				v3Res.FileBytes, v3BPR, v3Dur/time.Duration(len(queries)), savedPct)
			if v3Res.FileBytes >= v2Res.FileBytes {
				t.Fatalf("expected V3 %d < V2 %d", v3Res.FileBytes, v2Res.FileBytes)
			}
		})
	}
}

func TestFreezerBoundedTransactionIndexCompactionAndIncrementalSwap(t *testing.T) {
	dir := t.TempDir()
	runEntries := [][]TransactionIndexEntry{
		buildOrderedV3TestEntries(600, 0, 100, 16, 11),
		buildOrderedV3TestEntries(600, 100, 100, 16, 12),
		buildOrderedV3TestEntries(100, 200, 100, 16, 13),
		buildOrderedV3TestEntries(100, 300, 100, 16, 14),
	}
	for idx, entries := range runEntries {
		start := uint64(idx * 100)
		end := start + 100
		res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate:    transactionIndexTestIterator(entries),
		}, transactionIndexVersionV2)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatal(err)
		}
	}

	f := testPublishFreezer(t, dir, 400)
	defer func() { _ = f.txIndex.Close() }()

	if !f.HasBoundedTransactionIndexCompaction(500) {
		t.Fatal("expected bounded pair [200,300)+[300,400) under maxRows=500")
	}

	origStore := f.txIndex
	untouched0 := origStore.runs[0]
	untouched1 := origStore.runs[1]

	// Run concurrent readers while performing incremental swap under -race.
	stopReaders := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
				locs, err := f.TransactionIndexCandidates(runEntries[2][0].Hash)
				if err != nil || len(locs) == 0 {
					t.Errorf("concurrent candidate read failed: %v %v", locs, err)
					return
				}
			}
		}
	}()

	merged, err := f.CompactTransactionIndexBoundedContext(context.Background(), 500)
	close(stopReaders)
	wg.Wait()
	if err != nil || !merged {
		t.Fatalf("CompactTransactionIndexBoundedContext merged=%t err=%v", merged, err)
	}

	if f.txIndex != origStore || len(f.txIndex.runs) != 3 {
		t.Fatalf("store pointer/runs unexpected: sameStore=%t len=%d", f.txIndex == origStore, len(f.txIndex.runs))
	}
	if f.txIndex.runs[0] != untouched0 || f.txIndex.runs[1] != untouched1 {
		t.Fatal("incremental merge swap unexpectedly reopened untouched runs")
	}
	if f.txIndex.runs[2].Version() != transactionIndexVersion || f.txIndex.runs[2].StartBlock() != 200 || f.txIndex.runs[2].EndBlock() != 400 {
		t.Fatalf("merged run unexpected: v=%d [%d,%d)", f.txIndex.runs[2].Version(), f.txIndex.runs[2].StartBlock(), f.txIndex.runs[2].EndBlock())
	}

	// Obsolete source files [200,300) and [300,400) must be deleted.
	if _, err := os.Stat(TransactionIndexRunPath(dir, 200, 300)); !os.IsNotExist(err) {
		t.Fatalf("obsolete left run still exists: %v", err)
	}
	if _, err := os.Stat(TransactionIndexRunPath(dir, 300, 400)); !os.IsNotExist(err) {
		t.Fatalf("obsolete right run still exists: %v", err)
	}

	// Only oversized pair [0,100)+[100,200) (1200 rows) remains eligible.
	if f.HasBoundedTransactionIndexCompaction(500) {
		t.Fatal("unexpectedly reported bounded compaction available for 1200-row pair under maxRows=500")
	}
	if !f.HasBoundedTransactionIndexCompaction(1500) {
		t.Fatal("expected 1200-row pair eligible under maxRows=1500")
	}
	for _, entries := range runEntries {
		locs, err := f.TransactionIndexCandidates(entries[10].Hash)
		if err != nil || len(locs) == 0 {
			t.Fatalf("post-merge candidate lookup failed: %v %v", locs, err)
		}
	}
}

func TestOpenTransactionIndexRunStreamingDirectoryValidationAndConcurrentCandidates(t *testing.T) {
	dir := t.TempDir()
	// PrefixBits=14 creates 16,385 directory entries (> 8192 chunk size) to cover multi-chunk validation.
	entries := buildOrderedV3TestEntries(200, 0, 100, 16, 7)
	runPath := filepath.Join(dir, "multi_chunk.gtxi")
	if _, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
		PrefixBits: 14,
		StartBlock: 0,
		EndBlock:   100,
		Iterate:    transactionIndexTestIterator(entries),
	}); err != nil {
		t.Fatalf("build multi-chunk run: %v", err)
	}

	run, err := OpenTransactionIndexRun(runPath)
	if err != nil {
		t.Fatalf("open multi-chunk run: %v", err)
	}
	if err := run.Verify(); err != nil {
		run.Close()
		t.Fatalf("verify multi-chunk run: %v", err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				e := entries[(offset+i)%len(entries)]
				got, err := run.Candidates(e.Hash)
				if err != nil || len(got) == 0 || got[0] != e.Location {
					errs <- os.ErrInvalid
					return
				}
			}
		}(g * 17)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		run.Close()
		t.Fatalf("concurrent Candidates failed: %v", err)
	}
	run.Close()

	// Flip a byte in the second directory chunk and verify streaming CRC rejects it.
	raw, err := os.ReadFile(runPath)
	if err != nil {
		t.Fatal(err)
	}
	badChunkPath := filepath.Join(dir, "bad_dir_crc.gtxi")
	bad := append([]byte(nil), raw...)
	bad[int(transactionIndexHeaderSize)+transactionIndexDirectoryChunkEntries*8+7] ^= 0x01
	if err := os.WriteFile(badChunkPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenTransactionIndexRun(badChunkPath); err == nil {
		t.Fatal("corrupted second directory chunk accepted")
	}
}
