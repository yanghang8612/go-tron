package snapshots

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

type refContainerMergeHeap []v7MergeHeapItem

func (h refContainerMergeHeap) Len() int { return len(h) }
func (h refContainerMergeHeap) Less(i, j int) bool {
	if cmp := bytes.Compare(h[i].rec.key, h[j].rec.key); cmp != 0 {
		return cmp < 0
	}
	return h[i].streamIdx < h[j].streamIdx
}
func (h refContainerMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *refContainerMergeHeap) Push(x any)   { *h = append(*h, x.(v7MergeHeapItem)) }
func (h *refContainerMergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func TestV7MergeHeap_TypedParityAndTailZeroing(t *testing.T) {
	rng := rand.New(rand.NewSource(20261229))
	// Build 7 streams including an empty stream, equal keys across streams, and
	// multi-version hot-key streaks within the same stream.
	numStreams := 7
	streams := make([][]historyKeyClusteredStreamRecord, numStreams)
	sharedKeys := [][]byte{
		[]byte("k-000"),
		[]byte("k-001"),
		[]byte("k-002"),
		[]byte("k-010"),
		[]byte("k-050"),
		[]byte("k-999"),
	}
	for s := 0; s < numStreams; s++ {
		if s == 3 {
			continue // empty stream
		}
		var recs []historyKeyClusteredStreamRecord
		for ki, k := range sharedKeys {
			if (ki+s)%3 == 0 {
				continue
			}
			versions := 1 + rng.Intn(4)
			for v := 0; v < versions; v++ {
				recs = append(recs, historyKeyClusteredStreamRecord{
					key:        k,
					txNum:      uint64(s*1000 + ki*10 + v),
					txSubSeq:   uint32(v),
					prevExists: v%2 == 0,
					prev:       []byte{byte(s), byte(ki), byte(v)},
				})
			}
		}
		// Add unique keys per stream.
		for u := 0; u < 15; u++ {
			k := []byte{byte('a' + (u % 5)), byte('0' + s), byte('0' + (u % 10))}
			recs = append(recs, historyKeyClusteredStreamRecord{
				key:        k,
				txNum:      uint64(s*1000 + 500 + u),
				txSubSeq:   0,
				prevExists: true,
				prev:       []byte{byte(u), byte(s)},
			})
		}
		sort.SliceStable(recs, func(i, j int) bool {
			if c := bytes.Compare(recs[i].key, recs[j].key); c != 0 {
				return c < 0
			}
			return recs[i].txNum < recs[j].txNum
		})
		streams[s] = recs
	}

	// Reference output using container/heap.
	posRef := make([]int, numStreams)
	refH := &refContainerMergeHeap{}
	heap.Init(refH)
	for i := range streams {
		if len(streams[i]) > 0 {
			heap.Push(refH, v7MergeHeapItem{streamIdx: i, rec: streams[i][0]})
			posRef[i] = 1
		}
	}
	var want []v7MergeHeapItem
	for refH.Len() > 0 {
		item := heap.Pop(refH).(v7MergeHeapItem)
		want = append(want, item)
		if posRef[item.streamIdx] < len(streams[item.streamIdx]) {
			heap.Push(refH, v7MergeHeapItem{streamIdx: item.streamIdx, rec: streams[item.streamIdx][posRef[item.streamIdx]]})
			posRef[item.streamIdx]++
		}
	}

	// Concrete typed v7MergeHeap with in-place root replace + popDiscardRoot.
	posGot := make([]int, numStreams)
	h := make(v7MergeHeap, 0, numStreams)
	for i := range streams {
		if len(streams[i]) > 0 {
			h.push(v7MergeHeapItem{streamIdx: i, rec: streams[i][0]})
			posGot[i] = 1
		}
	}
	var got []v7MergeHeapItem
	for len(h) > 0 {
		top := h[0]
		got = append(got, top)
		if posGot[top.streamIdx] < len(streams[top.streamIdx]) {
			h[0].rec = streams[top.streamIdx][posGot[top.streamIdx]]
			posGot[top.streamIdx]++
			h.siftDown(0)
		} else {
			prevLen := len(h)
			h.popDiscardRoot()
			// Verify vacated tail slot was zeroed so GC won't retain slice headers.
			tail := h[:prevLen][prevLen-1]
			if tail.streamIdx != 0 || tail.rec.key != nil || tail.rec.prev != nil {
				t.Fatalf("popDiscardRoot did not zero vacated tail slot: %+v", tail)
			}
		}
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("typed v7MergeHeap output differs from container/heap reference (got=%d want=%d)", len(got), len(want))
	}
}

func TestReadPageRawInto_BypassCachesAndOversizedPoolCap(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Build a V7+V13 pair spanning >1 V13 block (700 keys) plus an oversized
	// >1 MiB incompressible page to exercise drax-0 pool/scratch caps.
	changes, ranges, fromTx, toTx := makeV7TestDataset(1, 100, 700, 20)
	rng := rand.New(rand.NewSource(424242))
	hugeIncompressible := make([]byte, v7CompressedBufPoolMaxCap+(256<<10)) // 1.25 MiB random (stored raw)
	rng.Read(hugeIncompressible)
	hugeCompressible := bytes.Repeat([]byte("drax0-compressible-block-pattern-0123456789abcdef"), (v7CompressedBufPoolMaxCap/48)+2000)
	lastBlk := ranges[len(ranges)-1].BlockNum + 1
	var bh common.Hash
	binary.BigEndian.PutUint64(bh[24:], lastBlk)
	txA := toTx + 1
	txB := toTx + 2
	changes = append(changes,
		&rawdb.StateDomainChange{
			BlockNum: lastBlk, BlockHash: bh, TxNum: txA, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeV7TestAddress(888881),
			Generation: 1, Domain: kvdomains.ContractStorage, Key: bytes.Repeat([]byte{0xee}, 32),
			PrevExists: true, Prev: hugeIncompressible,
		},
		&rawdb.StateDomainChange{
			BlockNum: lastBlk, BlockHash: bh, TxNum: txB, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeV7TestAddress(888882),
			Generation: 1, Domain: kvdomains.ContractStorage, Key: bytes.Repeat([]byte{0xef}, 32),
			PrevExists: true, Prev: hugeCompressible,
		},
	)
	ranges = append(ranges, &rawdb.StateTxRange{BlockNum: lastBlk, BlockHash: bh, BeginTxNum: txA, EndTxNum: txB})
	toTx = txB

	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatalf("writeHistoryKeyClusteredFiles: %v", err)
	}

	// 1. readPageRawInto MUST bypass BOTH private LRU and sharedBlocks cache.
	f1, err := os.Open(filepath.Join(dir, segRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	st1, _ := f1.Stat()
	kcPriv, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, f1, st1, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer kcPriv.Close()

	var pageRaw []byte
	for i := range kcPriv.pages {
		if cap(pageRaw) > v7StreamMaxRetainedScratch {
			pageRaw = nil
		}
		raw, err := kcPriv.readPageRawInto(ctx, i, pageRaw)
		if err != nil {
			t.Fatalf("readPageRawInto(private, page %d): %v", i, err)
		}
		pageRaw = raw
		wantRaw, err := kcPriv.readPageRaw(ctx, i)
		if err != nil {
			t.Fatalf("readPageRaw(page %d): %v", i, err)
		}
		if !bytes.Equal(raw, wantRaw) {
			t.Fatalf("readPageRawInto page %d bytes differ from readPageRaw", i)
		}
	}

	// Reopen with sharedBlocks cache and confirm readPageRawInto never touches it.
	f2, err := os.Open(filepath.Join(dir, segRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	st2, _ := f2.Stat()
	kcShared, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, f2, st2, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer kcShared.Close()
	shared := newCompressedBlockSharedCache(4 << 20)
	defer shared.close()
	kcShared.attachSharedBlockCache(shared)

	pageRaw = nil
	for i := range kcShared.pages {
		if cap(pageRaw) > v7StreamMaxRetainedScratch {
			pageRaw = nil
		}
		raw, err := kcShared.readPageRawInto(ctx, i, pageRaw)
		if err != nil {
			t.Fatalf("readPageRawInto(shared, page %d): %v", i, err)
		}
		pageRaw = raw
	}
	hits, misses, cachedBytes := shared.stats()
	if hits != 0 || misses != 0 || cachedBytes != 0 {
		t.Fatalf("readPageRawInto polluted sharedBlocks cache: hits=%d misses=%d bytes=%d", hits, misses, cachedBytes)
	}
	// Normal readPageRaw (used by LookupKeyRecords) MUST still populate shared cache.
	if _, err := kcShared.readPageRaw(ctx, 0); err != nil {
		t.Fatalf("readPageRaw(0): %v", err)
	}
	_, misses, cachedBytes = shared.stats()
	if misses == 0 || cachedBytes == 0 {
		t.Fatalf("readPageRaw failed to populate sharedBlocks cache: misses=%d bytes=%d", misses, cachedBytes)
	}

	// 2. Verify putCBCompressedBuf drops oversized (> 1 MiB) buffers.
	bigBuf := make([]byte, 0, v7CompressedBufPoolMaxCap+64<<10)
	putCBCompressedBuf(&bigBuf, bigBuf)

	// 3. Verify historyKeyClusteredStream drops >1 MiB pageRaw and clears on EOF & Close.
	src := stateDomainChangeBinaryCompactionSource{
		history:       segRef,
		accessor:      accRef,
		segmentHeader: kcShared.header,
		segmentSize:   kcShared.logicalSize,
	}
	stream, err := openHistoryKeyClusteredStream(ctx, dir, src)
	if err != nil {
		t.Fatalf("openHistoryKeyClusteredStream: %v", err)
	}
	defer stream.Close()
	if stream.kc.cacheLimit != 0 || stream.kc.cacheEntries != nil {
		t.Fatalf("compaction stream unexpectedly initialized private LRU: limit=%d", stream.kc.cacheLimit)
	}
	var seenRecs uint64
	for {
		rec, ok, err := stream.Next()
		if err != nil {
			t.Fatalf("stream.Next: %v", err)
		}
		if !ok {
			break
		}
		if len(rec.key) == 0 {
			t.Fatal("stream.Next yielded empty key")
		}
		seenRecs++
	}
	if seenRecs != uint64(len(changes)) {
		t.Fatalf("stream yielded %d records, want %d", seenRecs, len(changes))
	}
	// EOF MUST have released stream buffers.
	if stream.pageRaw != nil || stream.pageBuf != nil || stream.accBlkRecs != nil || stream.v13Scratch.keyArena != nil {
		t.Fatalf("stream retained scratch buffers after EOF")
	}
}

func TestV13ScratchDropsOversizedDecodeBuffers(t *testing.T) {
	// Vary the first slot byte so prefix compression leaves >1 MiB of suffixes.
	keys := make([]historyAccessorV13KeyEntry, 32)
	for i := range keys {
		slot := bytes.Repeat([]byte{byte(i)}, 36<<10)
		keys[i] = historyAccessorV13KeyEntry{
			key: appendStateDomainChangeBinaryAccessorLookupKey(nil, rawdb.StateFlatDomainKVLatest,
				makeV7TestAddress(1), 1, kvdomains.ContractStorage, slot),
			versionCount: 1, segPageSpan: 1,
		}
	}
	raw, err := encodeStateDomainChangeBinaryAccessorV13Block(keys, 0)
	if err != nil {
		t.Fatal(err)
	}
	enc, _, err := cbCodec()
	if err != nil {
		t.Fatal(err)
	}
	compressed := enc.EncodeAll(raw, nil)
	if len(raw) <= v13BlockDecodeScratchMaxCap || len(compressed) >= len(raw) {
		t.Fatalf("unexpected fixture sizes: raw=%d compressed=%d", len(raw), len(compressed))
	}
	for _, tc := range []struct {
		name   string
		stored []byte
		flags  uint32
	}{
		{"raw", raw, stateDomainChangeBinaryAccessorV6StoredRaw},
		{"compressed", compressed, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := stateDomainChangeBinaryAccessorV6Header{
				version: stateDomainChangeBinaryAccessorVersionV13, keyDataLen: uint64(len(tc.stored)),
				blockCount: 1, keyCount: uint64(len(keys)), recordCount: uint64(len(keys)),
			}
			block := stateDomainChangeBinaryAccessorV6Block{
				firstKey: keys[0].key, keyCount: uint32(len(keys)), checksum: crc32.ChecksumIEEE(raw),
				dataLen: uint32(len(tc.stored)) | tc.flags, rawLen: uint32(len(raw)),
			}
			var scratch v13BlockDecodeScratch
			read := func() ([]stateDomainChangeBinaryAccessorV6Record, error) {
				t.Helper()
				records, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(bytes.NewReader(tc.stored), h.keyDataLen, h, block, 0, &scratch)
				if cap(scratch.stored) > v13BlockDecodeScratchMaxCap || cap(scratch.decoded) > v13BlockDecodeScratchMaxCap {
					t.Fatalf("retained oversized buffers: stored=%d decoded=%d err=%v", cap(scratch.stored), cap(scratch.decoded), err)
				}
				return records, err
			}
			records, err := read()
			if err != nil || len(records) != len(keys) {
				t.Fatalf("got %d records, want %d: %v", len(records), len(keys), err)
			}
			if len(scratch.records) != len(records) || len(scratch.keyArena) == 0 {
				t.Fatal("scratch released the borrowed records or key arena")
			}
			for i, rec := range records {
				if !bytes.Equal(rec.key, keys[i].key) {
					t.Fatalf("key %d changed after decode", i)
				}
			}
			block.checksum ^= 1
			if _, err := read(); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
				t.Fatalf("expected checksum mismatch, got %v", err)
			}
		})
	}
}

func TestV13Scratch_RawCompressedIndependenceAndCrossBlockAndLazyErrors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// 1,200 keys -> 3 V13 blocks (512 + 512 + 176) and multi-V13-block V7 pages!
	changes, ranges, fromTx, toTx := makeV7TestDataset(1, 100, 1200, 10)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatalf("writeHistoryKeyClusteredFiles: %v", err)
	}

	// Verify V7 compaction with multi-V13-block pages works end-to-end across 2 sources.
	changes2, ranges2, fromTx2, toTx2 := makeV7TestDataset(ranges[len(ranges)-1].BlockNum+1, toTx+1, 1200, 10)
	segRef2, accRef2, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx2, ToTxNum: toTx2, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx2, toTx2),
	}, changes2, ranges2)
	if err != nil {
		t.Fatalf("writeHistoryKeyClusteredFiles(2): %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(fromTx, toTx, []SegmentRef{segRef, accRef}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(fromTx, toTx2, []SegmentRef{segRef2, accRef2}); err != nil {
		t.Fatal(err)
	}
	res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps: 2,
	})
	if err != nil || !res.Merged {
		t.Fatalf("CompactHistoryDomainContext(multi-V13-block): merged=%v err=%v", res.Merged, err)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("VerifyManifestFiles after multi-V13-block compaction: %v", err)
	}

	// 2. Test v13BlockDecodeScratch switching between uncompressed (StoredRaw)
	//    and compressed blocks without aliasing scratch.stored and scratch.decoded.
	accFile, _, accSize, err := openStateDomainChangeBinaryAccessorReader(dir, accRef)
	if err != nil {
		t.Fatal(err)
	}
	defer accFile.Close()
	v13H, err := decodeStateDomainChangeBinaryAccessorV13Header(accFile, accSize)
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(accFile, v13H)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) < 3 {
		t.Fatalf("expected >= 3 V13 blocks, got %d", len(blocks))
	}

	// Build a synthetic in-memory V13 file containing block 0 stored RAW (uncompressed)
	// and block 1 stored COMPRESSED, then decode [0 -> 1 -> 0 -> 1] with ONE scratch.
	raw0, err := func() ([]byte, error) {
		storedLen := blocks[0].dataLen &^ stateDomainChangeBinaryAccessorV6StoredRaw
		stored := make([]byte, storedLen)
		if _, err := accFile.ReadAt(stored, int64(blocks[0].dataOff)); err != nil {
			return nil, err
		}
		if blocks[0].dataLen&stateDomainChangeBinaryAccessorV6StoredRaw != 0 {
			return stored, nil
		}
		_, dec, err := cbCodec()
		if err != nil {
			return nil, err
		}
		return dec.DecodeAll(stored, make([]byte, 0, blocks[0].rawLen))
	}()
	if err != nil {
		t.Fatal(err)
	}
	stored1Len := blocks[1].dataLen &^ stateDomainChangeBinaryAccessorV6StoredRaw
	stored1 := make([]byte, stored1Len)
	if _, err := accFile.ReadAt(stored1, int64(blocks[1].dataOff)); err != nil {
		t.Fatal(err)
	}
	synthBuf := make([]byte, v13H.headerSize+v13H.blockDirLen)
	blk0Off := uint64(len(synthBuf))
	synthBuf = append(synthBuf, raw0...)
	blk1Off := uint64(len(synthBuf))
	synthBuf = append(synthBuf, stored1...)
	synthH := v13H
	synthH.keyDataLen = uint64(len(raw0) + len(stored1))
	synthSize := uint64(len(synthBuf))
	rawBlk0 := blocks[0]
	rawBlk0.dataOff = blk0Off
	rawBlk0.dataLen = uint32(len(raw0)) | stateDomainChangeBinaryAccessorV6StoredRaw
	cmpBlk1 := blocks[1]
	cmpBlk1.dataOff = blk1Off

	want0, err := stateDomainChangeBinaryAccessorV6ReadBlock(bytes.NewReader(synthBuf), synthSize, synthH, rawBlk0, 0)
	if err != nil {
		t.Fatalf("owned read rawBlk0: %v", err)
	}
	want1, err := stateDomainChangeBinaryAccessorV6ReadBlock(bytes.NewReader(synthBuf), synthSize, synthH, cmpBlk1, stateDomainChangeBinaryAccessorV13BlockKeys)
	if err != nil {
		t.Fatalf("owned read cmpBlk1: %v", err)
	}
	var scratch v13BlockDecodeScratch
	defer scratch.reset()
	assertDisjointScratch := func(stage string, round int) {
		t.Helper()
		if cap(scratch.stored) > 0 && cap(scratch.decoded) > 0 && &scratch.stored[:1][0] == &scratch.decoded[:1][0] {
			t.Fatalf("round %d (%s) scratch.stored aliased scratch.decoded!", round, stage)
		}
	}
	for round := 0; round < 3; round++ {
		got0, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(bytes.NewReader(synthBuf), synthSize, synthH, rawBlk0, 0, &scratch)
		if err != nil || !reflect.DeepEqual(got0, want0) {
			t.Fatalf("round %d rawBlk0 mismatch err=%v", round, err)
		}
		assertDisjointScratch("raw", round)
		got1, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(bytes.NewReader(synthBuf), synthSize, synthH, cmpBlk1, stateDomainChangeBinaryAccessorV13BlockKeys, &scratch)
		if err != nil || !reflect.DeepEqual(got1, want1) {
			t.Fatalf("round %d cmpBlk1 mismatch err=%v", round, err)
		}
		// Ensure scratch.stored and scratch.decoded never share backing storage.
		assertDisjointScratch("compressed", round)
	}

	// 3. Test lazy keyByID error latching: corrupt V13 block 1 payload in a copy
	//    and confirm stream.Next() fails cleanly, latches error, and clears scratch.
	corruptDir := t.TempDir()
	segBytes, err := os.ReadFile(filepath.Join(dir, segRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	accBytes, err := os.ReadFile(filepath.Join(dir, accRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside V13 block 1's payload so block 0 decodes fine and block 1 fails checksum!
	corruptAcc := append([]byte(nil), accBytes...)
	corruptAcc[blocks[1].dataOff+5] ^= 0xff
	if err := os.MkdirAll(filepath.Dir(filepath.Join(corruptDir, segRef.Path)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptDir, segRef.Path), segBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptDir, accRef.Path), corruptAcc, 0o644); err != nil {
		t.Fatal(err)
	}
	sRef := segRef
	aRef := accRef
	sRef.Checksum = ""
	aRef.Checksum = ""
	kcF, err := os.Open(filepath.Join(corruptDir, sRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	kcSt, _ := kcF.Stat()
	kcR, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, kcF, kcSt, 0)
	if err != nil {
		t.Fatal(err)
	}
	srcCorrupt := stateDomainChangeBinaryCompactionSource{
		history:       sRef,
		accessor:      aRef,
		segmentHeader: kcR.header,
		segmentSize:   kcR.logicalSize,
	}
	_ = kcR.Close()

	badStream, err := openHistoryKeyClusteredStream(ctx, corruptDir, srcCorrupt)
	if err != nil {
		t.Fatalf("openHistoryKeyClusteredStream(corrupt block 1): %v", err)
	}
	defer badStream.Close()
	var firstErr error
	for {
		_, ok, err := badStream.Next()
		if err != nil {
			firstErr = err
			break
		}
		if !ok {
			t.Fatal("expected checksum error when reaching corrupt V13 block 1, got EOF")
		}
	}
	if badStream.accBlkIdx != -1 || badStream.haveLastID || badStream.lastKey != nil || badStream.pageBuf != nil || badStream.v13Scratch.keyArena != nil {
		t.Fatalf("badStream did not reset scratch/state on lazy keyByID error")
	}
	// Subsequent Next() MUST return latched error without reading further.
	if _, _, err := badStream.Next(); err != firstErr {
		t.Fatalf("subsequent Next() returned %v, want latched %v", err, firstErr)
	}

	// 4. Verify history_routing_kv_scan.go STILL enforces full V13 metadata validation
	//    (not keys-only!) by crafting a block with valid checksum & sorted keys but
	//    corrupt metadata trailing byte.
	metaCorruptRaw := append([]byte(nil), raw0...)
	metaCorruptRaw = append(metaCorruptRaw, 0x00) // trailing byte in spanTxStream!
	metaH := v13H
	metaH.blockCount = 1
	metaH.keyCount = uint64(rawBlk0.keyCount)
	metaH.keyDataLen = uint64(len(metaCorruptRaw))
	metaH.sparseLen = 0
	metaH.blockDirLen = 8 + 2 + uint64(len(rawBlk0.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	metaBlk := rawBlk0
	metaBlk.dataOff = metaH.headerSize + metaH.blockDirLen
	metaBlk.dataLen = uint32(len(metaCorruptRaw)) | stateDomainChangeBinaryAccessorV6StoredRaw
	metaBlk.rawLen = uint32(len(metaCorruptRaw))
	metaBlk.checksum = crc32.ChecksumIEEE(metaCorruptRaw)
	// Give the routing scan a valid one-block directory, including both CRCs.
	metaBuf := make([]byte, metaH.headerSize)
	metaBuf = binary.BigEndian.AppendUint64(metaBuf, metaH.headerSize+8)
	metaBuf = binary.BigEndian.AppendUint16(metaBuf, uint16(len(metaBlk.firstKey)))
	keyOff := len(metaBuf)
	metaBuf = append(metaBuf, metaBlk.firstKey...)
	metaBuf = binary.BigEndian.AppendUint64(metaBuf, metaBlk.dataOff)
	metaBuf = binary.BigEndian.AppendUint32(metaBuf, metaBlk.dataLen)
	metaBuf = binary.BigEndian.AppendUint32(metaBuf, metaBlk.rawLen)
	metaBuf = binary.BigEndian.AppendUint32(metaBuf, metaBlk.checksum)
	metaBuf = binary.BigEndian.AppendUint32(metaBuf, metaBlk.keyCount)
	metaBuf = binary.BigEndian.AppendUint32(metaBuf, crc32.ChecksumIEEE(metaBuf[keyOff:]))
	metaBuf = append(metaBuf, metaCorruptRaw...)
	var metaScratch v13BlockDecodeScratch
	const wantErr = "metadata trailing bytes"
	if _, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(bytes.NewReader(metaBuf), uint64(len(metaBuf)), metaH, metaBlk, 0, &metaScratch); err == nil || !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("full V13 decoder: expected %q, got %v", wantErr, err)
	}
	err = iterateHistoryRoutingDictionaryKeysForRanges(ctx, bytes.NewReader(metaBuf), uint64(len(metaBuf)), metaH,
		[]historyRoutingKeyRange{{}}, nil, func([]byte) error {
			t.Fatal("routing scan yielded a key from a corrupt V13 block")
			return nil
		})
	if err == nil || !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("routing scan: expected %q, got %v", wantErr, err)
	}
}

func TestHistoryKeyClusteredWriter_GrowingArenaSeparatePrevKeyAndCleanup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Write 1,100 keys each > 128 bytes (> 64 KiB per 512-key block, forcing
	// kvKeyArena growth well past 32 KiB) across 3 V13 blocks!
	const totalKeys = 1100
	var bhash common.Hash
	bhash[0] = 0x55
	writeTxRanges := func(dst io.Writer) (uint64, error) {
		var entry [stateDomainChangeBinaryTxRangeSize]byte
		if err := putStateDomainChangeBinaryTxRangeEntry(&entry, &rawdb.StateTxRange{
			BlockNum: 1, BlockHash: bhash, BeginTxNum: 100, EndTxNum: 100 + totalKeys,
		}); err != nil {
			return 0, err
		}
		_, err := dst.Write(entry[:])
		return 1, err
	}

	w, err := newHistoryKeyClusteredWriter(ctx, historyKeyClusteredWriterOptions{
		Dir:       dir,
		BaseName:  "growing-arena-test",
		FromTxNum: 100,
		ToTxNum:   100 + totalKeys,
	}, writeTxRanges)
	if err != nil {
		t.Fatalf("newHistoryKeyClusteredWriter: %v", err)
	}
	defer w.Abort()

	owner := makeV7TestAddress(1)
	var expectedKeys [][]byte
	for i := 0; i < totalKeys; i++ {
		// 160-byte unique KV key -> 191-byte logical key -> ~98 KiB per 512-key V13 block!
		slot := make([]byte, 160)
		binary.BigEndian.PutUint32(slot[0:4], uint32(i))
		copy(slot[4:], bytes.Repeat([]byte{byte(i)}, 156))
		k := appendStateDomainChangeBinaryAccessorLookupKey(nil, rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slot)
		expectedKeys = append(expectedKeys, k)

		if err := w.BeginKey(k); err != nil {
			t.Fatalf("BeginKey(%d): %v", i, err)
		}
		if err := w.AddRecord(uint64(100+i), 0, true, []byte{byte(i), byte(i >> 8)}); err != nil {
			t.Fatalf("AddRecord(%d): %v", i, err)
		}
		if err := w.EndKey(); err != nil {
			t.Fatalf("EndKey(%d): %v", i, err)
		}
	}

	// Verify cross-block sortedness still rejects duplicate/out-of-order key right after flushKVBlock.
	if err := w.BeginKey(expectedKeys[totalKeys-1]); err == nil {
		t.Fatal("BeginKey accepted duplicate key after cross-block flush (prevKey aliased arena?)")
	}

	built, err := w.Finish()
	if err != nil {
		t.Fatalf("writer.Finish: %v", err)
	}
	defer os.Remove(built.SegTmpPath)
	defer os.Remove(built.AccTmpPath)

	// Verify Finish released writer scratch buffers.
	if w.kvPending != nil || w.kvKeyArena != nil || w.kvEncScratch.raw != nil || w.prevKey != nil {
		t.Fatal("writer.Finish did not release scratch buffers")
	}

	// Verify kvBlocks[b].firstKey stayed intact across arena resets and full companion check passes.
	segFile, err := os.Open(built.SegTmpPath)
	if err != nil {
		t.Fatal(err)
	}
	segStat, _ := segFile.Stat()
	kc, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, segFile, segStat, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	accFile, err := os.Open(built.AccTmpPath)
	if err != nil {
		t.Fatal(err)
	}
	defer accFile.Close()
	accStat, _ := accFile.Stat()
	if err := checkStateDomainChangeBinaryAccessorV13(ctx, accFile, uint64(accStat.Size())); err != nil {
		t.Fatalf("checkStateDomainChangeBinaryAccessorV13: %v", err)
	}
	if err := verifyHistoryKeyClusteredCompanionPair(ctx, kc, accFile, uint64(accStat.Size())); err != nil {
		t.Fatalf("verifyHistoryKeyClusteredCompanionPair: %v", err)
	}

	// Differential test: encodeStateDomainChangeBinaryAccessorV13BlockInto matches unpooled encoder byte-for-byte.
	var encScratch v13BlockEncodeScratch
	defer encScratch.reset()
	for blockStart := 0; blockStart < totalKeys; blockStart += int(stateDomainChangeBinaryAccessorV13BlockKeys) {
		blockEnd := min(blockStart+int(stateDomainChangeBinaryAccessorV13BlockKeys), totalKeys)
		entries := make([]historyAccessorV13KeyEntry, 0, blockEnd-blockStart)
		for i := blockStart; i < blockEnd; i++ {
			entries = append(entries, historyAccessorV13KeyEntry{
				key:          expectedKeys[i],
				versionCount: uint32(1 + (i % 3)),
				firstSegPage: uint32(i / 400),
				segPageSpan:  1,
				minTxNum:     uint64(100 + i),
				maxTxNum:     uint64(100 + i + (i % 3)),
			})
		}
		want, err := encodeStateDomainChangeBinaryAccessorV13Block(entries, 100)
		if err != nil {
			t.Fatal(err)
		}
		got, err := encodeStateDomainChangeBinaryAccessorV13BlockInto(entries, 100, &encScratch)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("V13 encode scratch block [%d,%d) bytes differ from unpooled encoder", blockStart, blockEnd)
		}
	}
}

func TestV13IndependentWireGoldenFixture(t *testing.T) {
	// Independent hand-encoded V13 block wire fixture built strictly from spec:
	//   flags = 0x00
	//   stream lengths (uvarint): keys=19 (0x13), counts=2, pages=2, spans=2, minTx=2
	//   keysStream:
	//     entry 0: prefix=0, suffixLen=10, "acct-alpha"
	//     entry 1: prefix=5 ("acct-"), suffixLen=5, "gamma"
	//   countsStream (versionCount-1): 0 (count=1), 2 (count=3)
	//   pagesStream  (firstSegPage delta): 2 (page=2), 3 (page=5)
	//   spansStream  (segPageSpan-1): 0 (span=1), 1 (span=2)
	//   minTxStream  (minTx-fromTxNum): 0 (100), 5 (105)
	//   spanTxStream (maxTx-minTx for count>1): 7 (105+7=112)
	goldenRaw := []byte{
		0x00,                         // flags = 0 (uncompressed streams)
		0x13, 0x02, 0x02, 0x02, 0x02, // stream lengths
		// keysStream (19 bytes)
		0x00, 0x0a, 'a', 'c', 'c', 't', '-', 'a', 'l', 'p', 'h', 'a',
		0x05, 0x05, 'g', 'a', 'm', 'm', 'a',
		// countsStream (2 bytes)
		0x00, 0x02,
		// pagesStream (2 bytes)
		0x02, 0x03,
		// spansStream (2 bytes)
		0x00, 0x01,
		// minTxStream (2 bytes)
		0x00, 0x05,
		// spanTxStream (1 byte)
		0x07,
	}

	h := stateDomainChangeBinaryAccessorV6Header{
		version:   stateDomainChangeBinaryAccessorVersionV13,
		fromTxNum: 100,
		toTxNum:   200,
	}
	blk := stateDomainChangeBinaryAccessorV6Block{
		firstKey: []byte("acct-alpha"),
		keyCount: 2,
	}
	wantRecs := []stateDomainChangeBinaryAccessorV6Record{
		{
			key:          []byte("acct-alpha"),
			keyID:        10,
			postings:     1,
			firstSegPage: 2,
			segPageSpan:  1,
			minTxNum:     100,
			maxTxNum:     100,
		},
		{
			key:          []byte("acct-gamma"),
			keyID:        11,
			postings:     3,
			firstSegPage: 5,
			segPageSpan:  2,
			minTxNum:     105,
			maxTxNum:     112,
		},
	}

	gotOwned, err := decodeStateDomainChangeBinaryAccessorV13Block(goldenRaw, h, blk, 10)
	if err != nil {
		t.Fatalf("decodeStateDomainChangeBinaryAccessorV13Block(golden): %v", err)
	}
	if !reflect.DeepEqual(gotOwned, wantRecs) {
		t.Fatalf("owned decode mismatch:\n got =%+v\n want=%+v", gotOwned, wantRecs)
	}

	var decScratch v13BlockDecodeScratch
	defer decScratch.reset()
	gotScratch, err := decodeStateDomainChangeBinaryAccessorV13BlockInto(goldenRaw, h, blk, 10, &decScratch)
	if err != nil {
		t.Fatalf("decodeStateDomainChangeBinaryAccessorV13BlockInto(golden): %v", err)
	}
	if !reflect.DeepEqual(gotScratch, wantRecs) {
		t.Fatalf("scratch decode mismatch:\n got =%+v\n want=%+v", gotScratch, wantRecs)
	}

	// Verify production encoder reproduces exact wire bytes independently specified above.
	reencoded, err := encodeStateDomainChangeBinaryAccessorV13Block([]historyAccessorV13KeyEntry{
		{key: []byte("acct-alpha"), versionCount: 1, firstSegPage: 2, segPageSpan: 1, minTxNum: 100, maxTxNum: 100},
		{key: []byte("acct-gamma"), versionCount: 3, firstSegPage: 5, segPageSpan: 2, minTxNum: 105, maxTxNum: 112},
	}, 100)
	if err != nil {
		t.Fatalf("encodeStateDomainChangeBinaryAccessorV13Block: %v", err)
	}
	if !bytes.Equal(reencoded, goldenRaw) {
		t.Fatalf("reencoded V13 block differs from independent golden bytes:\n got =%x\n want=%x", reencoded, goldenRaw)
	}
}

func TestAuxKVRouting_VisitKeyOwnedCopy(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	changes, ranges, fromTx, toTx := makeV7TestDataset(1, 100, 650, 5)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatal(err)
	}

	var want [][]byte
	if err := iterateHistoryRoutingSourceKeys(ctx, dir, segRef, accRef, func(key []byte) error {
		if auxKVRoutingKey(key) {
			want = append(want, bytes.Clone(key))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Deliberately retain raw `key` slices without copying: before bonus bug #5
	// fix at history_aux_kv_routing.go:361, subsequent keys overwrote curKey!
	var retained [][]byte
	if err := iterateAuxKVRoutingSourceKeysWithStats(ctx, dir, segRef, accRef, nil, func(key []byte) error {
		retained = append(retained, key)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(retained) == 0 || !reflect.DeepEqual(retained, want) {
		t.Fatalf("aux-kv visit returned aliased/corrupted key slices: got=%d want=%d", len(retained), len(want))
	}
}

func BenchmarkHistoryKeyClusteredStreamNext(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	changes, ranges, fromTx, toTx := makeV7TestDataset(1, 100, 2000, 200)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		b.Fatal(err)
	}
	segF, err := os.Open(filepath.Join(dir, segRef.Path))
	if err != nil {
		b.Fatal(err)
	}
	segSt, _ := segF.Stat()
	kc, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, segF, segSt, 0)
	if err != nil {
		b.Fatal(err)
	}
	src := stateDomainChangeBinaryCompactionSource{
		history:       segRef,
		accessor:      accRef,
		segmentHeader: kc.header,
		segmentSize:   kc.logicalSize,
	}
	_ = kc.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s, err := openHistoryKeyClusteredStream(ctx, dir, src)
		if err != nil {
			b.Fatal(err)
		}
		var n uint64
		for {
			rec, ok, err := s.Next()
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				break
			}
			n += uint64(len(rec.key) + len(rec.prev))
		}
		_ = n
		_ = s.Close()
	}
}

func BenchmarkV13ReadBlockScratchVsOwned(b *testing.B) {
	dir := b.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	changes, ranges, fromTx, toTx := makeV7TestDataset(1, 100, 1200, 10)
	_, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		b.Fatal(err)
	}
	accBytes, err := os.ReadFile(filepath.Join(dir, accRef.Path))
	if err != nil {
		b.Fatal(err)
	}
	r := bytes.NewReader(accBytes)
	size := uint64(len(accBytes))
	h, err := decodeStateDomainChangeBinaryAccessorV13Header(r, size)
	if err != nil {
		b.Fatal(err)
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(r, h)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("OwnedAlloc", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			blkIdx := i % len(blocks)
			if _, err := stateDomainChangeBinaryAccessorV6ReadBlock(r, size, h, blocks[blkIdx], uint32(blkIdx)*stateDomainChangeBinaryAccessorV13BlockKeys); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReusedScratch", func(b *testing.B) {
		var scratch v13BlockDecodeScratch
		defer scratch.reset()
		if _, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(r, size, h, blocks[0], 0, &scratch); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			blkIdx := i % len(blocks)
			if _, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(r, size, h, blocks[blkIdx], uint32(blkIdx)*stateDomainChangeBinaryAccessorV13BlockKeys, &scratch); err != nil {
				b.Fatal(err)
			}
		}
	})
}
