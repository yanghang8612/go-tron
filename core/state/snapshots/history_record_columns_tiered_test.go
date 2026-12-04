package snapshots

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestCompressedBlockFooterDecodedCacheLimit(t *testing.T) {
	makeLayout := func(pageSizes ...uint64) compressedBlockFooterLayout {
		var off uint64
		table := make([]cbBlock, 0, len(pageSizes))
		for _, sz := range pageSizes {
			table = append(table, cbBlock{uncompressedStart: off, compressedLen: 16, records: 1})
			off += sz
		}
		return compressedBlockFooterLayout{
			compressedBlockFooterInfo: compressedBlockFooterInfo{
				blockSize:  1,
				recCount:   uint64(len(pageSizes)),
				blockCount: uint64(len(pageSizes)),
				uncSize:    off,
			},
			table: table,
		}
	}

	cases := []struct {
		name      string
		layout    compressedBlockFooterLayout
		requested int
		want      int
	}{
		{
			name:      "128KiB keeps full 16-block cache",
			layout:    makeLayout(historyHeaderPrefixBytes, historyCompressChunkSize, historyCompressChunkSize),
			requested: cbCacheBlocks,
			want:      cbCacheBlocks,
		},
		{
			name:      "256KiB halves to 8 blocks (2 MiB)",
			layout:    makeLayout(historyHeaderPrefixBytes, 256<<10, 256<<10),
			requested: cbCacheBlocks,
			want:      8,
		},
		{
			name:      "1MiB cold pages cap to 2 blocks (2 MiB)",
			layout:    makeLayout(historyHeaderPrefixBytes, historyRecordColumnColdPageBytes-historyHeaderPrefixBytes, historyRecordColumnColdPageBytes, 300<<10),
			requested: cbCacheBlocks,
			want:      2,
		},
		{
			name:      "2MiB max reader page caps to 1 block (2 MiB)",
			layout:    makeLayout(historyHeaderPrefixBytes, historyRecordColumnReaderPageMax),
			requested: cbCacheBlocks,
			want:      1,
		},
		{
			name:      "requested=1 stays 1",
			layout:    makeLayout(historyHeaderPrefixBytes, historyRecordColumnColdPageBytes),
			requested: 1,
			want:      1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := compressedBlockFooterDecodedCacheLimit(tc.layout, tc.requested)
			if got != tc.want {
				t.Fatalf("compressedBlockFooterDecodedCacheLimit = %d, want %d", got, tc.want)
			}
		})
	}
}

func buildRealisticV6RawStream(t *testing.T, records int) ([]byte, []uint64) {
	t.Helper()
	raw := bytes.Repeat([]byte{0xa5}, historyHeaderPrefixBytes)
	offsets := make([]uint64, 0, records)
	for i := 0; i < records; i++ {
		offsets = append(offsets, uint64(len(raw)))
		n := 40 + (i*29)%140
		if i == 15000 {
			// Single payload spanning multiple 1 MiB pages to exercise opaque cross-boundary pages.
			n = historyRecordColumnColdPageBytes + 777
		}
		frame := binary.BigEndian.AppendUint32(nil, uint32(17+n))
		// Realistic clustered key IDs + monotonic tx numbers + repetitive state-like bytes.
		keyID := uint32((i/3)*7%4096 + (i % 13))
		frame = binary.BigEndian.AppendUint32(frame, keyID)
		frame = binary.BigEndian.AppendUint64(frame, uint64(100000+i/5))
		frame = append(frame, 1)
		frame = binary.BigEndian.AppendUint32(frame, uint32(n))
		var seed [8]byte
		binary.BigEndian.PutUint64(seed[:], uint64(keyID))
		sum := sha256.Sum256(seed[:])
		for j := 0; j < n; j++ {
			if j < 16 {
				frame = append(frame, 0)
			} else if j < 24 {
				frame = append(frame, byte((i+j)&0xff))
			} else {
				frame = append(frame, sum[j%32])
			}
		}
		raw = append(raw, frame...)
	}
	return raw, offsets
}

func TestRecordColumnColdStreamParallelResetAndMemoryBudget(t *testing.T) {
	dir := t.TempDir()
	raw, offsets := buildRealisticV6RawStream(t, 40000)

	writeStream := func(name string, cold bool) (string, snapshotFileMetadata, []byte) {
		var w *compressedBlockStreamWriter
		var err error
		if cold {
			w, err = newRecordColumnColdStreamWriterWorkers(dir, historyHeaderPrefixBytes, 4)
		} else {
			w, err = newRecordColumnStreamWriterWorkers(dir, historyHeaderPrefixBytes, 4)
		}
		if err != nil {
			t.Fatal(err)
		}
		defer w.Abort()

		if cold {
			// Exercise Reset() and confirm the custom cold encoder survives Reset().
			if _, err = w.Write(raw[:historyHeaderPrefixBytes+4096]); err != nil {
				t.Fatal(err)
			}
			if err = w.Reset(); err != nil {
				t.Fatal(err)
			}
			coldEnc, encErr := recordColumnColdEncoder()
			if encErr != nil {
				t.Fatal(encErr)
			}
			if w.body.enc != coldEnc {
				t.Fatal("cold zstd encoder lost across Reset()")
			}
		}

		buf := bufio.NewWriterSize(w, stateDomainChangeHistoryWriteBufferSize)
		if _, err = buf.Write(raw[:historyHeaderPrefixBytes]); err != nil {
			t.Fatal(err)
		}
		for i, off := range offsets {
			if err = w.NoteRecordHeader(off); err != nil {
				t.Fatalf("NoteRecordHeader(%d @ %d): %v", i, off, err)
			}
			end := uint64(len(raw))
			if i+1 < len(offsets) {
				end = offsets[i+1]
			}
			if _, err = buf.Write(raw[off:end]); err != nil {
				t.Fatal(err)
			}
		}
		if err = buf.Flush(); err != nil {
			t.Fatal(err)
		}
		headerPatch := []byte("coldhdr!")
		copy(raw[:len(headerPatch)], headerPatch)
		if _, err = w.WriteAt(headerPatch, 0); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name)
		meta, err := w.FinishWithMetadata(path)
		if err != nil {
			t.Fatal(err)
		}
		blob, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return path, meta, blob
	}

	stdPath, _, stdBlob := writeStream("std.seg", false)
	coldPath, coldMeta, coldBlob := writeStream("cold.seg", true)

	if !recordColumnFooterVersion(coldBlob) {
		t.Fatal("expected Format 5 record column footer version")
	}
	if string(coldBlob[len(coldBlob)-compressedBlockTrailerSize:len(coldBlob)-compressedBlockTrailerSize+8]) != compressedBlockRecordColumnsEndMagic {
		t.Fatal("expected gtcend05 trailer magic")
	}
	if coldMeta.size != uint64(len(coldBlob)) || coldMeta.checksum != sha256.Sum256(coldBlob) {
		t.Fatal("metadata mismatch on cold stream")
	}
	got, err := decompressBlockBlob(coldBlob)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("decompressBlockBlob mismatch: err=%v len=%d want=%d", err, len(got), len(raw))
	}
	if selected := recordColumnSelectedPages(t, coldPath); selected == 0 {
		t.Fatal("expected HRC2-transformed pages in 1 MiB cold segment")
	}
	if len(coldBlob) >= len(stdBlob) {
		t.Fatalf("expected 1 MiB SpeedBetterCompression cold stream (%d B) < 128 KiB SpeedDefault (%d B)", len(coldBlob), len(stdBlob))
	}
	t.Logf("Format 5 compression delta: 128KiB=%d B (%s) vs 1MiB-cold=%d B (%.2f%% smaller)",
		len(stdBlob), filepath.Base(stdPath), len(coldBlob), 100*float64(len(stdBlob)-len(coldBlob))/float64(len(stdBlob)))

	for _, limit := range []int{1, cbCacheBlocks} {
		r, err := openCompressedBlockReaderWithCacheLimit(coldPath, limit)
		if err != nil {
			t.Fatal(err)
		}
		other, err := openCompressedBlockReaderWithCacheLimit(coldPath, limit)
		if err != nil {
			r.Close()
			t.Fatal(err)
		}
		var maxPage uint64
		for i := range r.table {
			n, err := compressedBlockExpectedLen(r.table, r.uncSize, i)
			if err != nil {
				t.Fatal(err)
			}
			maxPage = max(maxPage, n)
		}
		if maxPage != historyRecordColumnColdPageBytes {
			t.Fatalf("max page size = %d, want %d", maxPage, historyRecordColumnColdPageBytes)
		}
		wantCacheLimit := 1
		if limit == cbCacheBlocks {
			wantCacheLimit = 2
		}
		if r.cacheLimit != wantCacheLimit {
			t.Fatalf("cacheLimit for requested=%d: got %d, want %d", limit, r.cacheLimit, wantCacheLimit)
		}

		var wg sync.WaitGroup
		for seed := int64(0); seed < 4; seed++ {
			wg.Add(1)
			go func(seed int64) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(seed))
				reader := r
				if seed%2 != 0 {
					reader = other
				}
				for j := 0; j < 60; j++ {
					off := rng.Intn(len(raw))
					n := min(4096, len(raw)-off)
					buf := make([]byte, n)
					count, err := reader.ReadAt(buf, int64(off))
					if err != nil || count != n || !bytes.Equal(buf, raw[off:off+n]) {
						t.Errorf("concurrent ReadAt off=%d n=%d err=%v", off, n, err)
						return
					}
				}
			}(seed)
		}
		wg.Wait()

		// Touch every block start to verify worst-case cache/scratch retention stays byte-budgeted.
		for _, b := range r.table {
			var one [1]byte
			if _, err = r.ReadAt(one[:], int64(b.uncompressedStart)); err != nil || one[0] != raw[b.uncompressedStart] {
				t.Fatalf("block boundary read @ %d: %v", b.uncompressedStart, err)
			}
		}
		retained := 0
		for _, c := range r.cache {
			retained += cap(c.bytes)
		}
		if len(r.cache) > wantCacheLimit || retained > cbCacheBlocks*historyCompressChunkSize {
			t.Fatalf("decoded cache budget exceeded: entries=%d/%d retained=%d B > %d B", len(r.cache), wantCacheLimit, retained, cbCacheBlocks*historyCompressChunkSize)
		}
		if cap(r.columnScratch) > historyRecordColumnColdPageBytes+historyRecordColumnHeader {
			t.Fatalf("columnScratch exceeded 1 MiB page bound: cap=%d", cap(r.columnScratch))
		}
		r.Close()
		other.Close()
	}
}

func TestHistoryMergeCompressionFormatForSteps(t *testing.T) {
	dir := t.TempDir()
	writeHeader := func(name string, version uint32) stateDomainChangeBinaryCompactionSource {
		var hdr [compressedBlockHeaderSize]byte
		copy(hdr[:8], compressedBlockMagic)
		binary.BigEndian.PutUint32(hdr[8:12], version)
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, hdr[:], 0600); err != nil {
			t.Fatal(err)
		}
		return stateDomainChangeBinaryCompactionSource{history: SegmentRef{Path: name}}
	}

	v5Src := []stateDomainChangeBinaryCompactionSource{writeHeader("v5.seg", compressedBlockRecordColumnsVersion)}
	cdcSrc := []stateDomainChangeBinaryCompactionSource{
		writeHeader("v5_a.seg", compressedBlockRecordColumnsVersion),
		writeHeader("cdc.seg", compressedBlockCDCVersion),
	}

	for _, env := range []string{"auto", historyCompressionAutoColumns} {
		t.Run("env="+env, func(t *testing.T) {
			t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", env)
			for _, steps := range []uint64{0, 1, 2, 8, 15} {
				got, err := historyMergeCompressionFormatForSteps(dir, v5Src, steps)
				if err != nil || got != "5" {
					t.Fatalf("steps=%d: got (%q, %v), want (%q, nil)", steps, got, err, "5")
				}
			}
			for _, steps := range []uint64{16, 32, 64} {
				got, err := historyMergeCompressionFormatForSteps(dir, v5Src, steps)
				if err != nil || got != historyCompressionRecordColumnsCold {
					t.Fatalf("steps=%d: got (%q, %v), want (%q, nil)", steps, got, err, historyCompressionRecordColumnsCold)
				}
			}
			// CDC sources always preserve Format 3 regardless of step count.
			got, err := historyMergeCompressionFormatForSteps(dir, cdcSrc, 64)
			if err != nil || got != "3" {
				t.Fatalf("cdc source steps=64: got (%q, %v), want (%q, nil)", got, err, "3")
			}
		})
	}

	for _, explicit := range []string{"1", "2", "3", "4", "5"} {
		t.Run("explicit="+explicit, func(t *testing.T) {
			t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", explicit)
			got, err := historyMergeCompressionFormatForSteps(dir, v5Src, 64)
			if err != nil || got != explicit {
				t.Fatalf("explicit %q steps=64: got (%q, %v), want (%q, nil)", explicit, got, err, explicit)
			}
		})
	}
}

func TestTieredColdCompactionEndToEndStep16(t *testing.T) {
	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "auto")

	const (
		stepCount     = 16
		recordsPerSeg = 2500
		totalRecords  = stepCount * recordsPerSeg
	)

	makeFixture := func(t *testing.T, dir string) []*rawdb.StateDomainChange {
		t.Helper()
		var refs []SegmentRef
		allChanges := make([]*rawdb.StateDomainChange, 0, totalRecords)
		for i := uint64(0); i < stepCount; i++ {
			from := i*recordsPerSeg + 1
			rows := v6StreamChanges(from, recordsPerSeg, 1, 96)
			part := writeV6StateDomainHistorySegmentForTest(t, dir, from, from+recordsPerSeg-1, rows)
			refs = append(refs, part...)
			allChanges = append(allChanges, rows...)
		}
		if err := PublishManifest(dir, NewManifest(1, totalRecords, refs)); err != nil {
			t.Fatal(err)
		}
		return allChanges
	}

	inspectMaxPage := func(t *testing.T, segPath string) (uint64, int) {
		t.Helper()
		r, err := openCompressedBlockReaderWithCacheLimit(segPath, cbCacheBlocks)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		if !r.recordColumns {
			t.Fatalf("expected Format 5 record columns for %s", segPath)
		}
		var maxPage uint64
		for i := range r.table {
			n, err := compressedBlockExpectedLen(r.table, r.uncSize, i)
			if err != nil {
				t.Fatal(err)
			}
			maxPage = max(maxPage, n)
		}
		return maxPage, r.cacheLimit
	}

	// 1) Compacting step=8 (< 16) stays at 128 KiB Format 5.
	dir8 := t.TempDir()
	makeFixture(t, dir8)
	res8, err := CompactHistoryDomain(dir8, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       8,
		DeleteObsolete: true,
	})
	if err != nil || !res8.Merged || res8.AggregationSteps != 8 {
		t.Fatalf("step=8 merge failed: res=%+v err=%v", res8, err)
	}
	var seg8Path string
	for _, ref := range res8.Segments {
		if ref.Kind == SegmentHistory {
			seg8Path = filepath.Join(dir8, ref.Path)
		}
	}
	maxPage8, cacheLimit8 := inspectMaxPage(t, seg8Path)
	if maxPage8 > historyRecordColumnPageMax || cacheLimit8 != cbCacheBlocks {
		t.Fatalf("step=8 expected <=128KiB pages & cacheLimit=%d, got maxPage=%d cacheLimit=%d", cbCacheBlocks, maxPage8, cacheLimit8)
	}

	// 2) Compacting step=16 (>= 16) tiers automatically to 1 MiB Format 5 cold pages.
	dir16 := t.TempDir()
	allChanges := makeFixture(t, dir16)
	res16, err := CompactHistoryDomain(dir16, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       16,
		DeleteObsolete: true,
	})
	if err != nil || !res16.Merged || res16.AggregationSteps != 16 {
		t.Fatalf("step=16 merge failed: res=%+v err=%v", res16, err)
	}
	var seg16Ref SegmentRef
	for _, ref := range res16.Segments {
		if ref.Kind == SegmentHistory {
			seg16Ref = ref
		}
	}
	seg16Path := filepath.Join(dir16, seg16Ref.Path)
	maxPage16, cacheLimit16 := inspectMaxPage(t, seg16Path)
	if maxPage16 != historyRecordColumnColdPageBytes {
		t.Fatalf("step=16 maxPage = %d, want %d (1 MiB)", maxPage16, historyRecordColumnColdPageBytes)
	}
	if cacheLimit16 != 2 {
		t.Fatalf("step=16 cacheLimit = %d, want 2 (2 MiB decoded budget)", cacheLimit16)
	}
	if recordColumnSelectedPages(t, seg16Path) == 0 {
		t.Fatal("step=16 merge did not emit HRC2 pages")
	}

	// Verify canonical logical stream + full History Restore match an independent raw oracle.
	oracleDir := t.TempDir()
	oracleRefs := writeV6StateDomainHistorySegmentForTest(t, oracleDir, 1, totalRecords, allChanges)
	if err := PublishManifest(oracleDir, NewManifest(1, totalRecords, oracleRefs)); err != nil {
		t.Fatal(err)
	}
	wantLogical, err := os.ReadFile(filepath.Join(oracleDir, oracleRefs[0].Path))
	if err != nil {
		t.Fatal(err)
	}
	r, n, _, err := openHistorySegmentForRead(dir16, seg16Ref)
	if err != nil {
		t.Fatal(err)
	}
	gotLogical, err := io.ReadAll(io.NewSectionReader(r, 0, int64(n)))
	r.Close()
	if err != nil || !bytes.Equal(gotLogical, wantLogical) {
		t.Fatalf("step=16 canonical stream differs from independent oracle: err=%v len=%d want=%d", err, len(gotLogical), len(wantLogical))
	}

	mgr, err := OpenManager(dir16)
	if err != nil {
		t.Fatal(err)
	}
	actualDB := rawdb.NewMemoryDatabase()
	defer actualDB.Close()
	stats, err := mgr.RestoreStateDomainHistory(actualDB, 1, totalRecords)
	if err != nil || stats.ChangesRestored != totalRecords || stats.TxRangesRestored != totalRecords {
		t.Fatalf("step=16 RestoreStateDomainHistory: stats=%+v err=%v", stats, err)
	}
}
