package snapshots

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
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
			name:      "256KiB cold pages halve to 8 blocks (2 MiB)",
			layout:    makeLayout(historyHeaderPrefixBytes, historyRecordColumnColdPageBytes-historyHeaderPrefixBytes, historyRecordColumnColdPageBytes, 180<<10),
			requested: cbCacheBlocks,
			want:      8,
		},
		{
			name:      "legacy 1MiB cold pages cap to 2 blocks (2 MiB)",
			layout:    makeLayout(historyHeaderPrefixBytes, (1<<20)-historyHeaderPrefixBytes, 1<<20, 300<<10),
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
		t.Fatal("expected HRC2-transformed pages in 256 KiB cold segment")
	}
	if len(coldBlob) >= len(stdBlob) {
		t.Fatalf("expected 256 KiB SpeedBetterCompression cold stream (%d B) < 128 KiB SpeedDefault (%d B)", len(coldBlob), len(stdBlob))
	}
	t.Logf("Format 5 compression delta: 128KiB=%d B (%s) vs 256KiB-cold=%d B (%.2f%% smaller)",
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
			wantCacheLimit = cbCacheBlocks * historyCompressChunkSize / historyRecordColumnColdPageBytes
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
			t.Fatalf("columnScratch exceeded 256 KiB page bound: cap=%d", cap(r.columnScratch))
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
	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", historyCompressionAutoColumns)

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

	// 2) Compacting step=16 (>= 16) tiers automatically to 256 KiB Format 5 cold pages.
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
		t.Fatalf("step=16 maxPage = %d, want %d (256 KiB)", maxPage16, historyRecordColumnColdPageBytes)
	}
	wantCacheLimit16 := cbCacheBlocks * historyCompressChunkSize / historyRecordColumnColdPageBytes
	if cacheLimit16 != wantCacheLimit16 {
		t.Fatalf("step=16 cacheLimit = %d, want %d (2 MiB decoded budget)", cacheLimit16, wantCacheLimit16)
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

func buildMixedRealisticV6Stream(t testing.TB, records int) ([]byte, []uint64) {
	t.Helper()
	raw := bytes.Repeat([]byte{0xa5}, historyHeaderPrefixBytes)
	offsets := make([]uint64, 0, records)
	for i := 0; i < records; i++ {
		offsets = append(offsets, uint64(len(raw)))
		// Mix realistic TRON state payloads: ~50% 32B storage slots (zero-prefixed
		// uint256 balances/allowances), ~35% ~110B account records, ~15% ~220B
		// higher-entropy contract/aux records.
		var n int
		switch i % 20 {
		case 0, 1, 2, 3, 4, 5, 6, 7, 8, 9:
			n = 32
		case 10, 11, 12, 13, 14, 15, 16:
			n = 96 + (i*17)%40
		default:
			n = 180 + (i*31)%80
		}
		frame := binary.BigEndian.AppendUint32(nil, uint32(17+n))
		// Mix hot keys (repeated across blocks) and cold keys (unique/sparse).
		var keyID uint32
		if i%3 == 0 {
			keyID = uint32((i / 7) % 1024)
		} else {
			keyID = uint32(1024 + (i*2654435761)%500000)
		}
		frame = binary.BigEndian.AppendUint32(frame, keyID)
		frame = binary.BigEndian.AppendUint64(frame, uint64(50_000_000+i/4))
		frame = append(frame, 1)
		frame = binary.BigEndian.AppendUint32(frame, uint32(n))
		var seed [8]byte
		binary.BigEndian.PutUint64(seed[:], uint64(keyID)^(uint64(i/16)<<32))
		sum := sha256.Sum256(seed[:])
		if n == 32 {
			// Uint256 storage value: 20 leading zero bytes + 12 value bytes.
			frame = append(frame, make([]byte, 20)...)
			for j := 0; j < 12; j++ {
				frame = append(frame, sum[j]^byte((i+j)&0xff))
			}
		} else {
			for j := 0; j < n; j++ {
				switch {
				case j < 20:
					frame = append(frame, sum[j]) // address-like prefix
				case j < 36:
					frame = append(frame, 0) // zeroed fields
				case j < 44:
					frame = append(frame, byte((i*13+j)&0xff)) // changing balance/time
				default:
					frame = append(frame, sum[j%32])
				}
			}
		}
		raw = append(raw, frame...)
	}
	return raw, offsets
}

func writeRecordColumnSweepSegment(tb testing.TB, dir, name string, raw []byte, offsets []uint64, pageBytes int, level zstd.EncoderLevel) (string, []byte) {
	tb.Helper()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithWindowSize(pageBytes))
	if err != nil {
		tb.Fatal(err)
	}
	defer enc.Close()
	w, err := newRecordColumnStreamWriterWithOptions(dir, pageBytes, historyHeaderPrefixBytes, 4, enc)
	if err != nil {
		tb.Fatal(err)
	}
	defer w.Abort()
	buf := bufio.NewWriterSize(w, stateDomainChangeHistoryWriteBufferSize)
	if _, err = buf.Write(raw[:historyHeaderPrefixBytes]); err != nil {
		tb.Fatal(err)
	}
	for i, off := range offsets {
		if err = w.NoteRecordHeader(off); err != nil {
			tb.Fatal(err)
		}
		end := uint64(len(raw))
		if i+1 < len(offsets) {
			end = offsets[i+1]
		}
		if _, err = buf.Write(raw[off:end]); err != nil {
			tb.Fatal(err)
		}
	}
	if err = buf.Flush(); err != nil {
		tb.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if _, err = w.FinishWithMetadata(path); err != nil {
		tb.Fatal(err)
	}
	blob, err := os.ReadFile(path)
	if err != nil {
		tb.Fatal(err)
	}
	return path, blob
}

func TestRecordColumnColdPageSizeSweep(t *testing.T) {
	raw, offsets := buildMixedRealisticV6Stream(t, 80_000)
	dir := t.TempDir()
	_, base128Default := writeRecordColumnSweepSegment(t, dir, "128k-def.seg", raw, offsets, 128<<10, zstd.SpeedDefault)

	sizes := []int{128 << 10, 256 << 10, 512 << 10, 1 << 20}
	blobs := make(map[int][]byte, len(sizes))
	paths := make(map[int]string, len(sizes))
	for _, sz := range sizes {
		p, b := writeRecordColumnSweepSegment(t, dir, fmt.Sprintf("cold-%dk.seg", sz>>10), raw, offsets, sz, zstd.SpeedBetterCompression)
		paths[sz] = p
		blobs[sz] = b
		// Verify reader decodes every tier identically.
		got, err := decompressBlockBlob(b)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("page=%dKiB round-trip mismatch: err=%v", sz>>10, err)
		}
	}
	// Verify legacy 1 MiB segments and new 256 KiB cold segments coexist in the
	// same compressedBlockSharedCache with exact byte accounting and zero errors.
	shared := newCompressedBlockSharedCache(32 << 20)
	defer shared.close()
	r1M, err := openCompressedBlockReaderWithCacheLimit(paths[1<<20], cbCacheBlocks)
	if err != nil {
		t.Fatal(err)
	}
	defer r1M.Close()
	r256K, err := openCompressedBlockReaderWithCacheLimit(paths[historyRecordColumnColdPageBytes], cbCacheBlocks)
	if err != nil {
		t.Fatal(err)
	}
	defer r256K.Close()
	r1M.attachSharedBlockCache(shared)
	r256K.attachSharedBlockCache(shared)
	for _, off := range []int{0, historyHeaderPrefixBytes, len(raw) / 3, (2 * len(raw)) / 3, len(raw) - 64} {
		n := min(64, len(raw)-off)
		b1, b2 := make([]byte, n), make([]byte, n)
		if _, err := r1M.ReadAt(b1, int64(off)); err != nil || !bytes.Equal(b1, raw[off:off+n]) {
			t.Fatalf("legacy 1MiB ReadAt(%d) mismatch: err=%v", off, err)
		}
		if _, err := r256K.ReadAt(b2, int64(off)); err != nil || !bytes.Equal(b2, raw[off:off+n]) {
			t.Fatalf("new 256KiB ReadAt(%d) mismatch: err=%v", off, err)
		}
	}
	if shared.total.Load() == 0 || shared.total.Load() > 32<<20 {
		t.Fatalf("shared cache total bytes out of bounds: %d", shared.total.Load())
	}
	ref1M := blobs[1<<20]
	t.Logf("raw=%d B (%.2f MiB), 128KiB-SpeedDefault=%d B (%.2fx)",
		len(raw), float64(len(raw))/(1<<20), len(base128Default), float64(len(raw))/float64(len(base128Default)))
	for _, sz := range sizes {
		b := blobs[sz]
		vs1M := 100 * (float64(len(b)) - float64(len(ref1M))) / float64(len(ref1M))
		vs128Def := 100 * (float64(len(b)) - float64(len(base128Default))) / float64(len(base128Default))
		slots := DefaultImmutableDecodedBlockCacheBytes / sz
		t.Logf("  page=%4d KiB (Better): %8d B (%.2fx) | vs 1MiB: %+6.2f%% | vs 128KiB-Def: %+6.2f%% | 192MiB cache=%4d blocks",
			sz>>10, len(b), float64(len(raw))/float64(len(b)), vs1M, vs128Def, slots)
	}
}

func BenchmarkRecordColumnColdPageDecode(b *testing.B) {
	raw, offsets := buildMixedRealisticV6Stream(b, 80_000)
	dir := b.TempDir()
	for _, tc := range []struct {
		name string
		size int
	}{
		{"128KiB", 128 << 10},
		{"256KiB", 256 << 10},
		{"512KiB", 512 << 10},
		{"1MiB", 1 << 20},
	} {
		path, blob := writeRecordColumnSweepSegment(b, dir, tc.name+".seg", raw, offsets, tc.size, zstd.SpeedBetterCompression)
		r, err := openCompressedBlockReaderWithCacheLimit(path, 1)
		if err != nil {
			b.Fatal(err)
		}
		// Pick a full interior data block (block 1..len-2).
		blkIdx := len(r.table) / 2
		blk := r.table[blkIdx]
		expected, err := compressedBlockExpectedLen(r.table, r.uncSize, blkIdx)
		if err != nil {
			b.Fatal(err)
		}
		start := compressedBlockHeaderSize + blk.compressedStart
		comp := append([]byte(nil), blob[start:start+blk.compressedLen]...)
		r.Close()

		b.Run(tc.name, func(b *testing.B) {
			dst := make([]byte, 0, int(expected))
			scratch := make([]byte, 0, int(expected)+historyRecordColumnHeader)
			b.SetBytes(int64(expected))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				dst, scratch, err = decodeRecordColumnStoredPage(comp, expected, dst, scratch)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
