package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func buildStage2P5V12Segment(t *testing.T, dir string, fromTx, toTx uint64, salt string, hotPostings int) (SegmentRef, SegmentRef, SegmentRef) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	tx := fromTx
	blk := fromTx
	seq := uint64(1)
	byBlock := make(map[uint64][]*rawdb.StateDomainChange)
	addRow := func(c *rawdb.StateDomainChange) {
		byBlock[c.BlockNum] = append(byBlock[c.BlockNum], c)
	}

	// Emit enough distinct owners repeated across AccountLatest and KVLatest
	// domains so V12 emits both the V10 owner dictionary and V11 tx-run table
	// alongside inline singletons and multi-posting lists.
	const ownerCount = 512
	for i := 0; i < ownerCount; i++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s/owner/%d", salt, i)))
		var owner common.Address
		owner[0] = common.AddressPrefixMainnet
		copy(owner[1:], sum[:20])
		useTx := fromTx + uint64(i)%max(uint64(1), toTx-fromTx+1)
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], useTx)
		addRow(&rawdb.StateDomainChange{
			BlockNum: useTx, BlockHash: bhash, TxNum: useTx, Seq: seq,
			FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner,
			PrevExists: true, Prev: bytes.Repeat([]byte{byte(i), byte(useTx)}, 16),
		})
		seq++
		addRow(&rawdb.StateDomainChange{
			BlockNum: useTx, BlockHash: bhash, TxNum: useTx, Seq: seq,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner,
			Generation: 1, Domain: kvdomains.AccountAssetV2, Key: []byte("1002000"),
			PrevExists: true, Prev: []byte{byte(i), byte(useTx), 0x01},
		})
		seq++
		addRow(&rawdb.StateDomainChange{
			BlockNum: useTx, BlockHash: bhash, TxNum: useTx, Seq: seq,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner,
			Generation: 1, Domain: kvdomains.AccountResourceAux, Key: nil,
			PrevExists: true, Prev: []byte{byte(i), 0x02},
		})
		seq++
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(i+1))
		addRow(&rawdb.StateDomainChange{
			BlockNum: useTx, BlockHash: bhash, TxNum: useTx, Seq: seq,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner,
			Generation: 1, Domain: kvdomains.ContractStorage, Key: slot[:],
			PrevExists: true, Prev: slot[:],
		})
		seq++
	}
	_ = tx
	_ = blk

	// Add a multi-posting hot key spanning remaining transactions.
	var hotOwner common.Address
	hotOwner[0] = common.AddressPrefixMainnet
	hotOwner[20] = 0xee
	var hotSlot [32]byte
	hotSlot[31] = 0x42
	for p := 0; p < hotPostings; p++ {
		useTx := fromTx + uint64(p)
		if useTx > toTx {
			useTx = toTx
		}
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], useTx)
		addRow(&rawdb.StateDomainChange{
			BlockNum: useTx, BlockHash: bhash, TxNum: useTx, Seq: uint64(10_000 + p),
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: hotOwner,
			Generation: 1, Domain: kvdomains.ContractStorage, Key: hotSlot[:],
			PrevExists: true, Prev: []byte{byte(p), byte(p >> 8), 0x77},
		})
	}

	// Add a 2-posting single-frame key near the middle so single-frame ordinal
	// bounds checks have a deterministic 2-byte base ordinal varint.
	var pairOwner common.Address
	pairOwner[0] = common.AddressPrefixMainnet
	pairOwner[20] = 0xef
	var pairSlot [32]byte
	pairSlot[31] = 0x99
	for p := 0; p < 2; p++ {
		useTx := fromTx + uint64(min(150+p, int(toTx-fromTx)))
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], useTx)
		addRow(&rawdb.StateDomainChange{
			BlockNum: useTx, BlockHash: bhash, TxNum: useTx, Seq: uint64(20_000 + p),
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: pairOwner,
			Generation: 1, Domain: kvdomains.ContractStorage, Key: pairSlot[:],
			PrevExists: true, Prev: []byte{0xaa, byte(p)},
		})
	}

	for b := fromTx; b <= toTx; b++ {
		rows := byBlock[b]
		if len(rows) == 0 {
			continue
		}
		for idx, row := range rows {
			row.Seq = uint64(idx + 1)
		}
		if err := rawdb.WriteStateTxRange(db, b, rows[0].BlockHash, b, b); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change dataset config")
	}
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTx, toTx, cfg.HistoryPath(fromTx, toTx))
	if err != nil {
		t.Fatalf("build V12 segment [%d,%d]: %v", fromTx, toTx, err)
	}
	var hRef, iRef, aRef SegmentRef
	for _, r := range refs {
		switch r.Kind {
		case SegmentHistory:
			hRef = r
		case SegmentInverted:
			iRef = r
		case SegmentAccessor:
			aRef = r
		}
	}
	if hRef.Path == "" || iRef.Path == "" || aRef.Path == "" {
		t.Fatalf("incomplete trio built: %+v", refs)
	}
	accData, err := os.ReadFile(filepath.Join(dir, aRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	ah, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(accData), uint64(len(accData)))
	if err != nil {
		t.Fatalf("decode V12 accessor header: %v", err)
	}
	if ah.version != stateDomainChangeBinaryAccessorVersionV12 || ah.owners == nil || ah.txRuns == nil {
		t.Fatalf("expected V12 accessor with owners+txRuns, got v=%d owners=%v txRuns=%v", ah.version, ah.owners != nil, ah.txRuns != nil)
	}
	return hRef, aRef, iRef
}

func TestStage2P5ValidateSourcesV12FastPathAndV5Fallback(t *testing.T) {
	ctx := context.Background()

	t.Run("valid_v12_compaction_fast_path", func(t *testing.T) {
		dir := t.TempDir()
		h1, a1, i1 := buildStage2P5V12Segment(t, dir, 1, 200, "seg1", 150)
		h2, a2, i2 := buildStage2P5V12Segment(t, dir, 201, 400, "seg2", 150)
		if err := PublishManifest(dir, NewManifest(1, 400, []SegmentRef{h1, a1, i1, h2, a2, i2})); err != nil {
			t.Fatal(err)
		}
		// Verify checkStateDomainChangeBinaryCompactionSource takes the V12
		// SHA-256 + dictionaryDigest fast path without invoking the buffered
		// layout walker (zero validation-reader source reads).
		beforeReads := stateDomainChangeAccessorValidationSourceReadCounter.Snapshot().Count()
		if err := checkStateDomainChangeBinaryCompactionSource(ctx, dir, h1, i1, a1); err != nil {
			t.Fatalf("fast-path V12 validate-sources failed: %v", err)
		}
		if delta := stateDomainChangeAccessorValidationSourceReadCounter.Snapshot().Count() - beforeReads; delta != 0 {
			t.Fatalf("V12 fast-path validate-sources triggered %d layout-reader source reads, want 0", delta)
		}
		// Contrast: clearing Checksum forces the full layout walker.
		a1NoChecksum := a1
		a1NoChecksum.Checksum = ""
		beforeReads = stateDomainChangeAccessorValidationSourceReadCounter.Snapshot().Count()
		if err := checkStateDomainChangeBinaryCompactionSource(ctx, dir, h1, i1, a1NoChecksum); err != nil {
			t.Fatalf("checksum-less V12 validate-sources failed: %v", err)
		}
		if delta := stateDomainChangeAccessorValidationSourceReadCounter.Snapshot().Count() - beforeReads; delta == 0 {
			t.Fatal("checksum-less V12 validate-sources did not run layout walker")
		}

		res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
			DeleteObsolete:     true,
			SourceWorkers:      6,
			ETLBufferLimit:     8 << 20,
			CompressionWorkers: 6,
		})
		if err != nil || !res.Merged || res.SegmentsMerged != 2 {
			t.Fatalf("V12 fast-path compaction failed: %+v err=%v", res, err)
		}
		if _, err := VerifyLoadedManifestFiles(dir, NewManifest(1, 400, res.Segments), VerifyManifestOptions{
			RequireRegistered: true,
			RequireChecksums:  true,
		}); err != nil {
			t.Fatalf("compacted V12 output verification failed: %v", err)
		}
	})

	t.Run("corrupt_v12_kv_checksum_caught", func(t *testing.T) {
		dir := t.TempDir()
		h1, a1, i1 := buildStage2P5V12Segment(t, dir, 1, 200, "seg1", 40)
		h2, a2, i2 := buildStage2P5V12Segment(t, dir, 201, 400, "seg2", 40)
		if err := PublishManifest(dir, NewManifest(1, 400, []SegmentRef{h1, a1, i1, h2, a2, i2})); err != nil {
			t.Fatal(err)
		}
		// Flip a byte inside the posting section so header/footer parsing still
		// passes while physical SHA-256 checksum authentication fails.
		accPath := filepath.Join(dir, a1.Path)
		data, err := os.ReadFile(accPath)
		if err != nil {
			t.Fatal(err)
		}
		ah, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(data), uint64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		postingByte := ah.headerSize + ah.blockDirLen + ah.keyDataLen + 1
		data[postingByte] ^= 0xff
		if err := os.WriteFile(accPath, data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err = CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{SourceWorkers: 2})
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupt V12 .kv checksum err = %v, want checksum mismatch", err)
		}
	})

	t.Run("v12_dictionary_commitment_mismatch_caught", func(t *testing.T) {
		dir := t.TempDir()
		h1, a1, i1 := buildStage2P5V12Segment(t, dir, 1, 200, "seg1-a", 40)
		h2, a2, i2 := buildStage2P5V12Segment(t, dir, 201, 400, "seg2", 40)

		// Build an independent V12 trio with the exact same [1,200] tx range and
		// record count, but different keys (different dictionary commitment).
		altDir := t.TempDir()
		_, aAlt, _ := buildStage2P5V12Segment(t, altDir, 1, 200, "seg1-b", 40)
		altKV, err := os.ReadFile(filepath.Join(altDir, aAlt.Path))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, a1.Path), altKV, 0o600); err != nil {
			t.Fatal(err)
		}
		setStateDomainChangeBinaryRefMetadata(&a1, altKV)
		if err := PublishManifest(dir, NewManifest(1, 400, []SegmentRef{h1, a1, i1, h2, a2, i2})); err != nil {
			t.Fatal(err)
		}
		_, err = CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{SourceWorkers: 2})
		if err == nil || !strings.Contains(err.Error(), "dictionary commitment mismatch") {
			t.Fatalf("swapped V12 .kv err = %v, want dictionary commitment mismatch", err)
		}
	})

	t.Run("v12_empty_checksum_still_enforces_layout", func(t *testing.T) {
		dir := t.TempDir()
		h1, a1, i1 := buildStage2P5V12Segment(t, dir, 1, 200, "seg1", 40)
		accPath := filepath.Join(dir, a1.Path)
		data, err := os.ReadFile(accPath)
		if err != nil {
			t.Fatal(err)
		}
		ah, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(data), uint64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		// Corrupt the posting list payload while clearing Checksum on the ref:
		// without a manifest checksum, validate-sources must still walk layout
		// and reject the corrupt posting frame.
		postingByte := ah.headerSize + ah.blockDirLen + ah.keyDataLen + 1
		data[postingByte] ^= 0xff
		if err := os.WriteFile(accPath, data, 0o600); err != nil {
			t.Fatal(err)
		}
		a1.Checksum = ""
		err = checkStateDomainChangeBinaryCompactionSource(ctx, dir, h1, i1, a1)
		if err == nil {
			t.Fatal("empty-checksum corrupt V12 .kv accepted by checkStateDomainChangeBinaryCompactionSource")
		}
	})

	t.Run("v5_accessor_still_enforces_layout_validation", func(t *testing.T) {
		dir := t.TempDir()
		refs := append([]SegmentRef{},
			writeCompactionStateDomainChangeSegment(t, dir, 1, 2, binaryStateDomainChange(1, 1, 1, "a"))...)
		refs = append(refs, writeCompactionStateDomainChangeSegment(t, dir, 3, 3, binaryStateDomainChange(3, 3, 1, "b"))...)
		accessorRef := refs[1]
		data, err := os.ReadFile(filepath.Join(dir, accessorRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		if version := binary.BigEndian.Uint32(data[8:12]); version != stateDomainChangeBinaryVersionV5 {
			t.Fatalf("version = %d, want V5", version)
		}
		// Corrupt V5 exact recordIndex AND update the manifest checksum: V5 must
		// NOT skip layout validation even when Checksum is present and valid.
		recordIndexOffset := stateDomainChangeBinaryHeaderSize + stateDomainChangeBinaryAccessorV3HeaderExtra + stateDomainChangeBinaryAccessorV5FingerprintSize + stateDomainChangeBinaryAccessorV5OffsetSize
		binary.BigEndian.PutUint32(data[recordIndexOffset:recordIndexOffset+4], 99)
		setStateDomainChangeBinaryRefMetadata(&accessorRef, data)
		if err := os.WriteFile(filepath.Join(dir, accessorRef.Path), data, 0o600); err != nil {
			t.Fatal(err)
		}
		refs[1] = accessorRef
		if err := PublishManifest(dir, NewManifest(1, 3, refs)); err != nil {
			t.Fatal(err)
		}
		_, err = CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{})
		if err == nil {
			t.Fatal("corrupt V5 accessor with valid checksum was accepted")
		}
	})
}

type p5RangeCountingReaderAt struct {
	r          io.ReaderAt
	rangeStart int64
	rangeEnd   int64
	inRange    atomic.Int64
	total      atomic.Int64
}

func (c *p5RangeCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.total.Add(1)
	if off >= c.rangeStart && off < c.rangeEnd {
		c.inRange.Add(1)
	}
	return c.r.ReadAt(p, off)
}

func TestStage2P5V11V12OrdinalCheckAndV10OwnerCacheParity(t *testing.T) {
	t.Run("v11_v12_ordinal_check_catches_posting_corruption", func(t *testing.T) {
		dir := t.TempDir()
		_, aRef, _ := buildStage2P5V12Segment(t, dir, 1, 220, "ord-check", 260)
		orig, err := os.ReadFile(filepath.Join(dir, aRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(orig), uint64(len(orig))); err != nil {
			t.Fatalf("valid V12 failed checkStateDomainChangeBinaryAccessorV7: %v", err)
		}

		// Also verify V11 fixture passes.
		v11Data, _ := buildOwnerAccessorFixture(t, stateDomainChangeBinaryAccessorVersionV11, 400, true)
		if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(v11Data), uint64(len(v11Data))); err != nil {
			t.Fatalf("valid V11 failed checkStateDomainChangeBinaryAccessorV7: %v", err)
		}

		h, err := decodeStateDomainChangeBinaryAccessorV7Header(bytes.NewReader(orig), uint64(len(orig)))
		if err != nil {
			t.Fatal(err)
		}
		postingBase := h.headerSize + h.blockDirLen + h.keyDataLen

		// 1. Corrupt a posting payload byte (CRC mismatch).
		badCRC := bytes.Clone(orig)
		badCRC[postingBase+1] ^= 0x01
		if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(badCRC), uint64(len(badCRC))); err == nil {
			t.Fatal("accepted V12 accessor with corrupt posting CRC")
		}

		// 2. Locate the multi-frame hot key (> 128 postings) and forge:
		//    (a) mismatched firstTx in frame directory;
		//    (b) out-of-range ordinal in frame 1 with recomputed frame CRC;
		//    (c) out-of-order ordinal (frame 1 first ordinal <= frame 0 last ordinal) with recomputed CRC.
		blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(bytes.NewReader(orig), h)
		if err != nil {
			t.Fatal(err)
		}
		var hotRec stateDomainChangeBinaryAccessorV6Record
		var foundHot bool
		for bi, b := range blocks {
			recs, err := stateDomainChangeBinaryAccessorV6ReadBlock(bytes.NewReader(orig), uint64(len(orig)), h, b, uint32(bi*stateDomainChangeBinaryAccessorV6BlockKeys))
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range recs {
				if !rec.inline && rec.postings > stateDomainChangeBinaryAccessorV7FramePostings {
					hotRec = rec
					foundHot = true
					break
				}
			}
			if foundHot {
				break
			}
		}
		if !foundHot {
			t.Fatal("expected multi-frame hot key in V12 fixture")
		}
		dirInfo, err := stateDomainChangeBinaryAccessorV7OpenPostingDirectory(bytes.NewReader(orig), h, hotRec)
		if err != nil || dirInfo.single || dirInfo.frameCount < 2 {
			t.Fatalf("expected multi-frame directory, got %+v err=%v", dirInfo, err)
		}
		frame0, err := stateDomainChangeBinaryAccessorV7ReadPostingDirectoryFrame(bytes.NewReader(orig), h, hotRec, dirInfo, 0)
		if err != nil {
			t.Fatal(err)
		}
		frame1, err := stateDomainChangeBinaryAccessorV7ReadPostingDirectoryFrame(bytes.NewReader(orig), h, hotRec, dirInfo, 1)
		if err != nil {
			t.Fatal(err)
		}

		// (a) Forge frame1.firstTx.
		badFirstTx := bytes.Clone(orig)
		f1DirOff := dirInfo.base + dirInfo.prefixLen + stateDomainChangeBinaryAccessorV7FrameDirSize
		binary.BigEndian.PutUint64(badFirstTx[f1DirOff:f1DirOff+8], frame1.firstTx+1)
		if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(badFirstTx), uint64(len(badFirstTx))); err == nil {
			t.Fatal("accepted V12 multi-frame posting with forged firstTx")
		}

		// (b) Forge frame0 first ordinal to >= h.recordCount (matching exact byte
		//     length or rewriting frame0 payload with recomputed CRC and directory len).
		//     Simply test zero-delta (duplicate ordinal) inside frame1 with valid CRC.
		frame1Start := dirInfo.base + uint64(frame1.dataOff)
		frame1Raw := bytes.Clone(orig[frame1Start : frame1Start+uint64(frame1.dataLen)])
		// Skip first varint (base ordinal of frame1), then set second varint (delta) to 0.
		_, n0 := binary.Uvarint(frame1Raw)
		if n0 <= 0 || n0 >= len(frame1Raw) {
			t.Fatalf("unexpected frame1 varint length %d/%d", n0, len(frame1Raw))
		}
		// Ensure delta byte is 1-byte varint so replacing with 0 keeps exact length.
		if frame1Raw[n0]&0x80 == 0 {
			badOrder := bytes.Clone(orig)
			frame1Raw[n0] = 0
			copy(badOrder[frame1Start:], frame1Raw)
			binary.BigEndian.PutUint32(badOrder[f1DirOff+20:f1DirOff+24], crc32.ChecksumIEEE(frame1Raw))
			if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(badOrder), uint64(len(badOrder))); err == nil {
				t.Fatal("accepted V12 posting frame with non-increasing ordinal delta")
			}
		}

		// (c) Forge cross-frame regression: replace frame1's base ordinal with
		//     frame0's last ordinal (f0Last <= last.recordIndex) while keeping
		//     exact varint byte length, updating frame1.firstTx and frame1.crc
		//     so frame decode succeeds and only the cross-frame ordinal order
		//     check catches the regression.
		f0Rows, _, err := readHistoryAccessorOrdinalFrame(bytes.NewReader(orig), h, hotRec, frame0)
		if err != nil || len(f0Rows) == 0 {
			t.Fatalf("read frame0 rows: len=%d err=%v", len(f0Rows), err)
		}
		f1Rows, _, err := readHistoryAccessorOrdinalFrame(bytes.NewReader(orig), h, hotRec, frame1)
		if err != nil || len(f1Rows) == 0 {
			t.Fatalf("read frame1 rows: len=%d err=%v", len(f1Rows), err)
		}
		f0Last := f0Rows[len(f0Rows)-1].recordIndex
		f0LastTx, err := h.txRuns.TxNum(f0Last)
		if err != nil {
			t.Fatalf("TxNum(f0Last=%d): %v", f0Last, err)
		}
		origF1Raw := bytes.Clone(orig[frame1Start : frame1Start+uint64(frame1.dataLen)])
		_, origBaseLen := binary.Uvarint(origF1Raw)
		regressedBase := binary.AppendUvarint(nil, uint64(f0Last))
		if len(regressedBase) != origBaseLen {
			t.Fatalf("expected matching base varint len for f0Last=%d (%d) vs f1First=%d (%d)",
				f0Last, len(regressedBase), f1Rows[0].recordIndex, origBaseLen)
		}
		copy(origF1Raw[:origBaseLen], regressedBase)
		badCross := bytes.Clone(orig)
		copy(badCross[frame1Start:], origF1Raw)
		binary.BigEndian.PutUint64(badCross[f1DirOff:f1DirOff+8], f0LastTx)
		binary.BigEndian.PutUint32(badCross[f1DirOff+20:f1DirOff+24], crc32.ChecksumIEEE(origF1Raw))
		if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(badCross), uint64(len(badCross))); err == nil || !strings.Contains(err.Error(), "not ordered") {
			t.Fatalf("cross-frame regressed V12 ordinal err = %v, want not ordered", err)
		}

		// (d) Direct out-of-range ordinal check on V12: encode a single-frame
		//     posting with recordIndex == h.recordCount and matching CRC32 so
		//     decode passes varint/CRC and checkStateDomainChangeBinaryAccessorV7
		//     must catch uint64(p.recordIndex) >= h.recordCount.
		var singleRec stateDomainChangeBinaryAccessorV6Record
		var foundSingle bool
		for bi, b := range blocks {
			recs, err := stateDomainChangeBinaryAccessorV6ReadBlock(bytes.NewReader(orig), uint64(len(orig)), h, b, uint32(bi*stateDomainChangeBinaryAccessorV6BlockKeys))
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range recs {
				if !rec.inline && rec.postings >= 2 && rec.postings <= stateDomainChangeBinaryAccessorV7FramePostings {
					singleRec = rec
					foundSingle = true
					break
				}
			}
			if foundSingle {
				break
			}
		}
		if !foundSingle {
			t.Fatal("expected single-frame multi-posting key in V12 fixture")
		}
		singleStart := postingBase + singleRec.postingOff + 1
		origFrameLen, err := stateDomainChangeBinaryAccessorV7PostingListLength(bytes.NewReader(orig), h, singleRec)
		if err != nil {
			t.Fatal(err)
		}
		// Match exact byte length of original single-frame payload while putting
		// recordIndex == h.recordCount (out of bounds!).
		origPayloadLen := int(origFrameLen) - 5
		var forged []byte
		forged = binary.AppendUvarint(forged, h.recordCount)
		deltaLen := origPayloadLen - len(forged)
		if deltaLen < 1 {
			t.Fatalf("unexpected single-frame payload len %d vs oob varint len %d", origPayloadLen, len(forged))
		}
		// Pick a positive delta with exact uvarint length deltaLen.
		delta := uint64(1)
		for uvarintLen(delta) < deltaLen {
			delta <<= 7
		}
		forged = binary.AppendUvarint(forged, delta)
		if len(forged) != origPayloadLen {
			t.Fatalf("forged single-frame len = %d, want %d", len(forged), origPayloadLen)
		}
		badOOB := bytes.Clone(orig)
		copy(badOOB[singleStart:], forged)
		binary.BigEndian.PutUint32(badOOB[singleStart+uint64(len(forged)):], crc32.ChecksumIEEE(forged))
		if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(badOOB), uint64(len(badOOB))); err == nil || !strings.Contains(err.Error(), "outside segment bounds") {
			t.Fatalf("out-of-range V12 ordinal err = %v, want outside segment bounds", err)
		}

		// (e) Corrupt txRuns footer must still fail.
		badFooter := bytes.Clone(orig)
		badFooter[len(badFooter)-1] ^= 0x01
		if err := checkStateDomainChangeBinaryAccessorV7(bytes.NewReader(badFooter), uint64(len(badFooter))); err == nil {
			t.Fatal("accepted V12 with corrupt txRuns footer")
		}
	})

	t.Run("v10_owner_page_cache_exact_parity_and_fewer_reads", func(t *testing.T) {
		// Build a V12 (V10-owner + V11-txRuns) accessor with 512 owners repeated
		// across AccountLatest and multiple KVLatest domains so the owner
		// dictionary is profitable and consecutive 128-key blocks repeatedly
		// reference the exact same owner pages.
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		var bhash common.Hash
		bhash[31] = 1
		if err := rawdb.WriteStateTxRange(db, 1, bhash, 1, 1); err != nil {
			t.Fatal(err)
		}
		var rows []*rawdb.StateDomainChange
		var seq uint64 = 1
		for i := 0; i < 512; i++ {
			sum := sha256.Sum256([]byte(fmt.Sprintf("v10-cache-owner-%d", i)))
			var owner common.Address
			owner[0] = common.AddressPrefixMainnet
			copy(owner[1:], sum[:20])
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum: 1, BlockHash: bhash, TxNum: 1, Seq: seq,
				FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner,
				PrevExists: true, Prev: []byte{byte(i)},
			})
			seq++
			for _, dom := range []kvdomains.KVDomain{kvdomains.AccountAssetV2, kvdomains.AccountResourceAux, kvdomains.ContractStorage} {
				var key []byte
				if dom == kvdomains.AccountAssetV2 {
					key = []byte("1002000")
				} else if dom == kvdomains.ContractStorage {
					var slot [32]byte
					binary.BigEndian.PutUint64(slot[24:], uint64(i+1))
					key = slot[:]
				}
				rows = append(rows, &rawdb.StateDomainChange{
					BlockNum: 1, BlockHash: bhash, TxNum: 1, Seq: seq,
					FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner,
					Generation: 1, Domain: dom, Key: key,
					PrevExists: true, Prev: []byte{byte(i), byte(dom)},
				})
				seq++
			}
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
			t.Fatal(err)
		}
		t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
		refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 1, 1, "history/state-domain-change-v10-cache.seg")
		if err != nil {
			t.Fatal(err)
		}
		var aRef SegmentRef
		for _, ref := range refs {
			if ref.Kind == SegmentAccessor {
				aRef = ref
			}
		}
		accBytes, err := os.ReadFile(filepath.Join(dir, aRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		accSize := uint64(len(accBytes))
		h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(accBytes), accSize)
		if err != nil || h.owners == nil {
			t.Fatalf("expected V10+ owner dictionary, got h=%+v err=%v", h, err)
		}
		blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(bytes.NewReader(accBytes), h)
		if err != nil {
			t.Fatal(err)
		}
		ownerStart := int64(h.owners.prefixSize)
		ownerEnd := int64(h.owners.prefixSize + h.owners.dataLen + h.owners.dirLen)

		// Ground truth: uncached ReadBlock across all blocks.
		uncachedReader := &p5RangeCountingReaderAt{r: bytes.NewReader(accBytes), rangeStart: ownerStart, rangeEnd: ownerEnd}
		var wantKeys [][]byte
		for bi, b := range blocks {
			recs, err := stateDomainChangeBinaryAccessorV6ReadBlock(uncachedReader, accSize, h, b, uint32(bi*stateDomainChangeBinaryAccessorV6BlockKeys))
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range recs {
				wantKeys = append(wantKeys, append([]byte(nil), rec.key...))
			}
		}

		// Cached walk via iterateStateDomainChangeBinaryAccessorV6Keys.
		cachedReader := &p5RangeCountingReaderAt{r: bytes.NewReader(accBytes), rangeStart: ownerStart, rangeEnd: ownerEnd}
		var gotKeys [][]byte
		if _, err := iterateStateDomainChangeBinaryAccessorV6Keys(cachedReader, accSize, func(id uint32, key []byte) error {
			if int(id) != len(gotKeys) {
				return fmt.Errorf("keyID %d != %d", id, len(gotKeys))
			}
			gotKeys = append(gotKeys, append([]byte(nil), key...))
			return nil
		}); err != nil {
			t.Fatalf("iterateStateDomainChangeBinaryAccessorV6Keys: %v", err)
		}
		if !reflect.DeepEqual(gotKeys, wantKeys) {
			t.Fatalf("owner-cached key iteration diverged from uncached ReadBlock: got %d want %d", len(gotKeys), len(wantKeys))
		}
		if cachedReader.inRange.Load() >= uncachedReader.inRange.Load() {
			t.Fatalf("owner-page cache did not reduce owner-section reads: cached=%d uncached=%d", cachedReader.inRange.Load(), uncachedReader.inRange.Load())
		}
	})

	t.Run("validation_reader_four_windows_lru", func(t *testing.T) {
		const win = stateDomainChangeAccessorValidationWindowSize
		data := make([]byte, 6*win)
		for i := range data {
			data[i] = byte(i*31 + 7)
		}
		source := &countingStateDomainReaderAt{reader: bytes.NewReader(data)}
		reader := acquireStateDomainChangeAccessorValidationReader(source, uint64(len(data)))
		defer releaseStateDomainChangeAccessorValidationReader(&reader)

		// Alternate across 4 distinct windows (simulating dir, keys, owner-dir, owner-data):
		// must require only 4 underlying ReadAt calls.
		var buf [16]byte
		for iter := 0; iter < 200; iter++ {
			for w := 0; w < 4; w++ {
				off := int64(w*win + iter*16)
				if _, err := reader.ReadAt(buf[:], off); err != nil {
					t.Fatalf("ReadAt(%d): %v", off, err)
				}
				if !bytes.Equal(buf[:], data[off:off+16]) {
					t.Fatalf("ReadAt(%d) content mismatch", off)
				}
			}
		}
		if source.reads != 4 {
			t.Fatalf("4-region scan used %d source reads, want 4", source.reads)
		}
		// Touch windows 0, 1, 2 so window 3 becomes LRU; then read window 4.
		// Window 4 should evict window 3, keeping 0, 1, 2, 4 hot (total 5 reads).
		for _, w := range []int{0, 1, 2, 4, 0, 1, 2, 4} {
			off := int64(w * win)
			if _, err := reader.ReadAt(buf[:], off); err != nil {
				t.Fatalf("LRU ReadAt(%d): %v", off, err)
			}
			if !bytes.Equal(buf[:], data[off:off+16]) {
				t.Fatalf("LRU ReadAt(%d) mismatch", off)
			}
		}
		if source.reads != 5 {
			t.Fatalf("LRU eviction used %d source reads, want 5", source.reads)
		}
	})
}

func TestStage2P5WorkersETLAndCompressionWorkersParity(t *testing.T) {
	t.Run("resolve_source_workers_precedence_and_bounds", func(t *testing.T) {
		t.Setenv("GTRON_HISTORY_COMPACTION_SOURCE_WORKERS", "")
		for _, tc := range []struct {
			cfg   int
			want  int
			valid bool
		}{
			{cfg: 0, want: 2, valid: true},
			{cfg: 1, want: 1, valid: true},
			{cfg: 2, want: 2, valid: true},
			{cfg: 6, want: 6, valid: true},
			{cfg: 8, want: 8, valid: true},
			{cfg: -1, valid: false},
			{cfg: 9, valid: false},
		} {
			got, err := resolveHistoryCompactionSourceWorkers(tc.cfg)
			if (err == nil) != tc.valid || tc.valid && got != tc.want {
				t.Fatalf("resolve(%d) = (%d, %v), want (%d, valid=%t)", tc.cfg, got, err, tc.want, tc.valid)
			}
		}
		// Explicit env var overrides configured value.
		t.Setenv("GTRON_HISTORY_COMPACTION_SOURCE_WORKERS", "3")
		got, err := resolveHistoryCompactionSourceWorkers(6)
		if err != nil || got != 3 {
			t.Fatalf("env override resolve(6) = (%d, %v), want (3, nil)", got, err)
		}
		t.Setenv("GTRON_HISTORY_COMPACTION_SOURCE_WORKERS", "9")
		if _, err := resolveHistoryCompactionSourceWorkers(6); err == nil {
			t.Fatal("invalid env override was accepted")
		}
	})

	t.Run("collect_sources_six_workers_bound_and_order", func(t *testing.T) {
		candidates := make([]historyCompactionCandidate, 24)
		for i := range candidates {
			candidates[i].history.FromTxNum = uint64(i + 1)
		}
		entered := make(chan struct{}, len(candidates))
		release := make(chan struct{})
		var active, peak atomic.Int32
		var progress []uint64
		var sources []stateDomainChangeBinaryCompactionSource
		var runErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			sources, runErr = collectHistorySourcesOrdered(context.Background(), candidates, 6, func(_ context.Context, c historyCompactionCandidate) (stateDomainChangeBinaryCompactionSource, error) {
				n := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
				}
				entered <- struct{}{}
				<-release
				return stateDomainChangeBinaryCompactionSource{history: c.history}, nil
			}, func(n uint64) { progress = append(progress, n) })
		}()
		for range 6 {
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("six source workers did not start concurrently")
			}
		}
		if active.Load() != 6 {
			t.Errorf("active readers = %d, want 6", active.Load())
		}
		close(release)
		<-done
		if runErr != nil || len(sources) != len(candidates) || peak.Load() != 6 || active.Load() != 0 {
			t.Fatalf("sources=%d peak=%d active=%d err=%v", len(sources), peak.Load(), active.Load(), runErr)
		}
		for i := range candidates {
			if sources[i].history.FromTxNum != uint64(i+1) || progress[i] != uint64(i+1) {
				t.Fatalf("entry %d reordered: source=%+v progress=%d", i, sources[i].history, progress[i])
			}
		}
	})

	t.Run("compression_workers_6_and_etl_buffer_byte_identical_format5", func(t *testing.T) {
		// Verify default historyCompressionConcurrency stays capped at 4.
		if got := historyCompressionConcurrency(64); got != 4 {
			t.Fatalf("historyCompressionConcurrency(64) = %d, want 4", got)
		}
		t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
		t.Setenv("GTRON_HISTORY_COMPACTION_SOURCE_WORKERS", "")

		// Build > 1.5 MiB logical payload across 4 segments so parallel Format-5
		// compression (>= minParallelHistoryCompressionBytes = 1 MiB) activates.
		perSeg := uint64(400)
		var expected map[SegmentKind][]byte
		for _, tc := range []struct {
			name               string
			sourceWorkers      int
			etlBufferLimit     int
			compressionWorkers int
		}{
			{name: "serial_1", sourceWorkers: 1, etlBufferLimit: 0, compressionWorkers: 1},
			{name: "default_4", sourceWorkers: 2, etlBufferLimit: 1 << 20, compressionWorkers: 0},
			{name: "idle_6", sourceWorkers: 6, etlBufferLimit: 4 << 20, compressionWorkers: 6},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				var refs []SegmentRef
				for s := uint64(0); s < 4; s++ {
					from := s*perSeg + 1
					to := from + perSeg - 1
					refs = append(refs, writeV6StateDomainHistorySegmentForTest(t, dir, from, to, v6StreamChanges(from, perSeg, 4, 1024))...)
				}
				if err := PublishManifest(dir, NewManifest(1, 4*perSeg, refs)); err != nil {
					t.Fatal(err)
				}
				res, err := CompactHistoryDomainContext(context.Background(), dir, SegmentDatasetStateDomainChange, CompactionConfig{
					DeleteObsolete:     true,
					SourceWorkers:      tc.sourceWorkers,
					ETLBufferLimit:     tc.etlBufferLimit,
					CompressionWorkers: tc.compressionWorkers,
				})
				if err != nil || !res.Merged || res.SegmentsMerged != 4 {
					t.Fatalf("compact %s failed: %+v err=%v", tc.name, res, err)
				}
				got := make(map[SegmentKind][]byte, len(res.Segments))
				for _, ref := range res.Segments {
					b, err := os.ReadFile(filepath.Join(dir, ref.Path))
					if err != nil {
						t.Fatal(err)
					}
					got[ref.Kind] = b
				}
				if expected == nil {
					expected = got
				} else if !reflect.DeepEqual(got, expected) {
					t.Fatalf("%s produced different physical bytes from serial baseline", tc.name)
				}
				if _, err := VerifyLoadedManifestFiles(dir, NewManifest(1, 4*perSeg, res.Segments), VerifyManifestOptions{
					RequireRegistered: true,
					RequireChecksums:  true,
				}); err != nil {
					t.Fatalf("verify %s output: %v", tc.name, err)
				}
			})
		}

		// Invalid compression worker counts must be rejected.
		if _, err := createStateDomainChangeHistoryTempForCompaction(context.Background(), t.TempDir(), "history/bad.seg", true, "5", maxIdleHistoryCompressionWorkers+1); err == nil {
			t.Fatal("oversized compression worker count accepted")
		}
		if _, err := createStateDomainChangeHistoryTempForCompaction(context.Background(), t.TempDir(), "history/bad.seg", true, "5", -1); err == nil {
			t.Fatal("negative compression worker count accepted")
		}
	})
}

func TestStage2P5Step1BacklogPrioritySelection(t *testing.T) {
	makeCands := func(sizes []struct {
		steps uint64
		bytes uint64
	}) []historyCompactionCandidate {
		out := make([]historyCompactionCandidate, len(sizes))
		var tx uint64 = 1
		for i, item := range sizes {
			out[i] = historyCompactionCandidate{
				history: SegmentRef{
					Dataset:          SegmentDatasetStateDomainChange,
					Kind:             SegmentHistory,
					FromTxNum:        tx,
					ToTxNum:          tx + item.steps - 1,
					AggregationSteps: item.steps,
					Size:             item.bytes,
					Path:             fmt.Sprintf("history/seg-%05d.seg", i),
				},
			}
			tx += item.steps
		}
		return out
	}

	t.Run("step1_ge_256_prioritizes_pure_step1_ahead_of_step64_pair", func(t *testing.T) {
		var spec []struct {
			steps uint64
			bytes uint64
		}
		// Leading step=64+64 and step=16+16 that would normally be merged first.
		spec = append(spec,
			struct{ steps, bytes uint64 }{64, 500 << 20},
			struct{ steps, bytes uint64 }{64, 500 << 20},
			struct{ steps, bytes uint64 }{16, 150 << 20},
			struct{ steps, bytes uint64 }{16, 150 << 20},
		)
		for i := 0; i < 300; i++ {
			spec = append(spec, struct{ steps, bytes uint64 }{1, 48 << 20})
		}
		cands := makeCands(spec)
		var calls int
		readCost := func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			calls++
			return historyCompactionInputCost{bytes: c.history.Size, records: 10_000}, nil
		}
		cfg := CompactionConfig{
			MaxSteps:        1024,
			MaxInputBytes:   idleHistoryCompactionMaxInputBytes,
			MaxInputRecords: idleHistoryCompactionMaxInputRecords,
			MaxSources:      idleHistoryCompactionMaxSources,
		}
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, 1024, cfg, readCost)
		if err != nil || !ok {
			t.Fatalf("selection failed: ok=%v err=%v", ok, err)
		}
		// 64 * 48 MiB = 3.0 GiB fits under raised 4 GiB idle cap without bisecting!
		if len(sel.candidates) != 64 || sel.aggregationSteps != 64 {
			t.Fatalf("got len=%d steps=%d, want 64 pure step=1 leaves", len(sel.candidates), sel.aggregationSteps)
		}
		if sel.candidates[0].history.Path != "history/seg-00004.seg" {
			t.Fatalf("first candidate = %q, want history/seg-00004.seg", sel.candidates[0].history.Path)
		}
		for i, c := range sel.candidates {
			if c.history.effectiveAggregationSteps() != 1 {
				t.Fatalf("candidate %d has steps=%d, want 1", i, c.history.effectiveAggregationSteps())
			}
		}
		if calls > 64 {
			t.Fatalf("readCost calls = %d, want <= 64", calls)
		}
	})

	t.Run("step1_lt_256_resumes_oldest_first", func(t *testing.T) {
		var spec []struct {
			steps uint64
			bytes uint64
		}
		spec = append(spec,
			struct{ steps, bytes uint64 }{64, 500 << 20},
			struct{ steps, bytes uint64 }{64, 500 << 20},
		)
		for i := 0; i < idleStep1BacklogPriorityThreshold-1; i++ {
			spec = append(spec, struct{ steps, bytes uint64 }{1, 20 << 20})
		}
		cands := makeCands(spec)
		cfg := CompactionConfig{
			MaxSteps:        1024,
			MaxInputBytes:   idleHistoryCompactionMaxInputBytes,
			MaxInputRecords: idleHistoryCompactionMaxInputRecords,
			MaxSources:      idleHistoryCompactionMaxSources,
		}
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, 1024, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return historyCompactionInputCost{bytes: c.history.Size, records: 10_000}, nil
		})
		if err != nil || !ok {
			t.Fatalf("selection failed: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 || sel.aggregationSteps != 128 || sel.candidates[0].history.Path != "history/seg-00000.seg" {
			t.Fatalf("below threshold expected oldest-first [64,64]->128, got len=%d steps=%d first=%s",
				len(sel.candidates), sel.aggregationSteps, sel.candidates[0].history.Path)
		}
	})

	t.Run("unmergeable_oversized_step1_falls_back_cleanly", func(t *testing.T) {
		var spec []struct {
			steps uint64
			bytes uint64
		}
		spec = append(spec,
			struct{ steps, bytes uint64 }{2, 50 << 20},
			struct{ steps, bytes uint64 }{2, 50 << 20},
		)
		oversized := idleHistoryCompactionMaxInputBytes/2 + (128 << 20)
		for i := 0; i < idleStep1BacklogPriorityThreshold; i++ {
			spec = append(spec, struct{ steps, bytes uint64 }{1, oversized})
		}
		cands := makeCands(spec)
		cfg := CompactionConfig{
			MaxSteps:        1024,
			MaxInputBytes:   idleHistoryCompactionMaxInputBytes,
			MaxInputRecords: idleHistoryCompactionMaxInputRecords,
			MaxSources:      idleHistoryCompactionMaxSources,
		}
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, 1024, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return historyCompactionInputCost{bytes: c.history.Size, records: 10_000}, nil
		})
		if err != nil || !ok {
			t.Fatalf("fallback selection failed: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 || sel.aggregationSteps != 4 || sel.candidates[0].history.Path != "history/seg-00000.seg" {
			t.Fatalf("expected fallback to [2,2]->4, got len=%d steps=%d first=%s",
				len(sel.candidates), sel.aggregationSteps, sel.candidates[0].history.Path)
		}
	})
}

type p5DynamicSyncChain struct {
	syncing func() bool
}

func (*p5DynamicSyncChain) DB() AggregatorDB                { return nil }
func (*p5DynamicSyncChain) LatestSolidifiedBlockNum() int64 { return 100 }
func (c *p5DynamicSyncChain) SyncRemainingBlocks() (uint64, bool) {
	if c.syncing != nil && c.syncing() {
		return 1_000_000, true
	}
	return 0, false
}

// buildFastStep1BacklogFixture publishes count contiguous step=1 binary V6
// history trios without per-file fsync so 1,024-segment backlog tests stay fast.
func buildFastStep1BacklogFixture(t *testing.T, count int) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		t.Fatal(err)
	}
	refs := make([]SegmentRef, 0, count*3)
	for i := 1; i <= count; i++ {
		tx := uint64(i)
		changes := normalizeStateDomainChangesForBinary([]*rawdb.StateDomainChange{
			binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("acct-%05d", i)),
		})
		segData, idxRows, accData, err := encodeStateDomainChangeBinarySegmentV6(tx, tx, changes)
		if err != nil {
			t.Fatal(err)
		}
		idxData, err := encodeStateDomainChangeBinaryIndex(tx, tx, idxRows)
		if err != nil {
			t.Fatal(err)
		}
		hRef := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        tx,
			ToTxNum:          tx,
			AggregationSteps: 1,
			Path:             filepath.ToSlash(stateDomainChangeHistorySegmentPath(tx, tx)),
		}
		setStateDomainChangeBinaryRefMetadata(&hRef, segData)
		hRef.Path = contentAddressedSnapshotPath(hRef.Path, hRef.Checksum)
		aRef := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentAccessor,
			FromTxNum:        tx,
			ToTxNum:          tx,
			AggregationSteps: 1,
			Path:             stateDomainChangeBinaryAccessorPath(hRef.Path),
		}
		setStateDomainChangeBinaryRefMetadata(&aRef, accData)
		iRef := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentInverted,
			FromTxNum:        tx,
			ToTxNum:          tx,
			AggregationSteps: 1,
			Path:             stateDomainChangeBinaryIndexPath(hRef.Path),
		}
		setStateDomainChangeBinaryRefMetadata(&iRef, idxData)
		for _, f := range []struct {
			path string
			data []byte
		}{
			{hRef.Path, segData},
			{aRef.Path, accData},
			{iRef.Path, idxData},
		} {
			if err := os.WriteFile(filepath.Join(dir, f.path), f.data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		refs = append(refs, hRef, aRef, iRef)
	}
	if err := PublishManifest(dir, NewManifest(1, uint64(count), refs)); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestStage2P5IdleTwoPassBurstAndSafetyRechecks(t *testing.T) {
	t.Setenv("GTRON_HISTORY_COMPACTION_SOURCE_WORKERS", "")

	newIdleRunner := func(t *testing.T, dir string, chain ChainSource, probe func() maintenance.StoragePressure) *Runner {
		t.Helper()
		r := NewRunner(chain, Config{
			Dir:                      dir,
			Enabled:                  true,
			HistoryDataset:           SegmentDatasetStateDomainChange,
			HistoryCatchupMode:       HistoryCatchupThroughput,
			CatchupHeavyWorkCooldown: 3 * time.Second,
			MaxCompactionPasses:      1,
			CompactMaxSteps:          2,
			HeavyWorkGate:            maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second),
			HistoryLoadProbe:         probe,
			MetricsNamespace:         "test/" + strings.ReplaceAll(t.Name(), "/", "_") + "/",
		})
		t.Cleanup(r.cancel)
		r.historyLoad.syncSeenAt = time.Time{}
		r.historyLoad.level, r.historyLoad.good = 3, 3
		r.historyLoad.sample = healthyHistoryLoad(time.Now())
		r.historyLoad.lastAccepted = time.Now()
		// Start directly on the Stage-2 compaction fair-share slot so routing
		// turns don't run before Stage-2 compaction in this targeted test.
		r.compactionBudget.routingCompactionTurns = idleRoutingCompactionFairShareInterval
		return r
	}

	manifestGen := func(dir string) uint64 {
		m, err := loadProductionManifestReadOnly(dir)
		if err != nil {
			return 0
		}
		return m.Generation
	}

	t.Run("two_passes_under_heavy_backlog_and_1s_burst_cooldown", func(t *testing.T) {
		dir := buildFastStep1BacklogFixture(t, idleHeavyStep1BacklogThreshold)
		r := newIdleRunner(t, dir, &p5DynamicSyncChain{}, func() maintenance.StoragePressure {
			return healthyHistoryLoad(time.Now())
		})
		res, err := r.compactHistory(context.Background(), false)
		if err != nil {
			t.Fatalf("compactHistory: %v", err)
		}
		if !res.Merged || res.MergePasses != 2 || res.SegmentsMerged != 4 {
			t.Fatalf("heavy step=1 backlog result = %+v, want Merged=true MergePasses=2 SegmentsMerged=4", res)
		}
		if rem := r.cfg.HeavyWorkGate.CooldownRemaining(); rem <= 0 || rem > idleHistoryCompactionBurstCooldown {
			t.Fatalf("idle cpuBurstReady cooldown = %s, want (0, %s]", rem, idleHistoryCompactionBurstCooldown)
		}
		if res.RetryAfter <= 0 || res.RetryAfter > idleHistoryCompactionBurstCooldown {
			t.Fatalf("idle cpuBurstReady RetryAfter = %s, want (0, %s]", res.RetryAfter, idleHistoryCompactionBurstCooldown)
		}
	})

	t.Run("stops_after_pass_1_when_load_drops", func(t *testing.T) {
		dir := buildFastStep1BacklogFixture(t, idleHeavyStep1BacklogThreshold)
		r := newIdleRunner(t, dir, &p5DynamicSyncChain{}, func() maintenance.StoragePressure {
			if manifestGen(dir) >= 2 {
				p := healthyHistoryLoad(time.Now())
				p.Available = false
				return p
			}
			return healthyHistoryLoad(time.Now())
		})
		res, err := r.compactHistory(context.Background(), false)
		if err != nil {
			t.Fatalf("compactHistory: %v", err)
		}
		if !res.Merged || res.MergePasses != 1 || res.SegmentsMerged != 2 {
			t.Fatalf("expected stop after pass 1 on load drop, got %+v", res)
		}
	})

	t.Run("stops_after_pass_1_when_sync_becomes_active", func(t *testing.T) {
		dir := buildFastStep1BacklogFixture(t, idleHeavyStep1BacklogThreshold)
		chain := &p5DynamicSyncChain{
			syncing: func() bool { return manifestGen(dir) >= 2 },
		}
		r := newIdleRunner(t, dir, chain, func() maintenance.StoragePressure {
			return healthyHistoryLoad(time.Now())
		})
		res, err := r.compactHistory(context.Background(), false)
		if err != nil {
			t.Fatalf("compactHistory: %v", err)
		}
		if !res.Merged || res.MergePasses != 1 || res.SegmentsMerged != 2 {
			t.Fatalf("expected stop after pass 1 when sync activates, got %+v", res)
		}
	})

	t.Run("stops_after_pass_1_when_ctx_cancels", func(t *testing.T) {
		dir := buildFastStep1BacklogFixture(t, idleHeavyStep1BacklogThreshold)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r := newIdleRunner(t, dir, &p5DynamicSyncChain{}, func() maintenance.StoragePressure {
			if manifestGen(dir) >= 2 {
				cancel()
			}
			return healthyHistoryLoad(time.Now())
		})
		res, err := r.compactHistory(ctx, false)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled after pass 1, got err=%v res=%+v", err, res)
		}
		if !res.Merged || res.MergePasses != 1 || res.SegmentsMerged != 2 {
			t.Fatalf("expected pass 1 merged before cancel stop, got %+v", res)
		}
	})

	t.Run("below_1024_threshold_runs_single_pass", func(t *testing.T) {
		dir := buildFastStep1BacklogFixture(t, idleHeavyStep1BacklogThreshold-1)
		r := newIdleRunner(t, dir, &p5DynamicSyncChain{}, func() maintenance.StoragePressure {
			return healthyHistoryLoad(time.Now())
		})
		res, err := r.compactHistory(context.Background(), false)
		if err != nil {
			t.Fatalf("compactHistory: %v", err)
		}
		if !res.Merged || res.MergePasses != 1 || res.SegmentsMerged != 2 {
			t.Fatalf("below 1024 threshold expected 1 pass, got %+v", res)
		}
	})

	t.Run("non_burst_healthy_retains_3s_cooldown", func(t *testing.T) {
		dir := buildFastStep1BacklogFixture(t, 4)
		nonBurst := func() maintenance.StoragePressure {
			p := healthyHistoryLoad(time.Now())
			p.DeviceAwait = 5 * time.Millisecond // > 2ms: healthy level=3, but cpuBurstReady=false
			return p
		}
		r := newIdleRunner(t, dir, &p5DynamicSyncChain{}, nonBurst)
		r.historyLoad.sample = nonBurst()
		res, err := r.compactHistory(context.Background(), false)
		if err != nil || !res.Merged {
			t.Fatalf("non-burst healthy compactHistory: %+v err=%v", res, err)
		}
		if rem := r.cfg.HeavyWorkGate.CooldownRemaining(); rem <= idleHistoryCompactionBurstCooldown || rem > 3*time.Second {
			t.Fatalf("non-burst healthy cooldown = %s, want (%s, 3s]", rem, idleHistoryCompactionBurstCooldown)
		}
	})
}
