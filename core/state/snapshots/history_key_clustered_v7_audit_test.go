package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"unsafe"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// makeClusterableV7Changes produces deterministic multi-version state-domain
// changes over a small key pool so V7 key-clustering reliably saves space.
func makeClusterableV7Changes(startBlk, startTx uint64, numBlocks, rowsPerBlock, keyPool int) ([]*rawdb.StateDomainChange, []*rawdb.StateTxRange, uint64, uint64) {
	var changes []*rawdb.StateDomainChange
	var ranges []*rawdb.StateTxRange
	tx := startTx
	for b := 0; b < numBlocks; b++ {
		blk := startBlk + uint64(b)
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], blk)
		bhash[0] = 0xab
		beginTx := tx
		for r := 0; r < rowsPerBlock; r++ {
			if r > 0 && r%2 == 0 {
				tx++
			}
			id := (b*rowsPerBlock + r) % keyPool
			owner := makeV7TestAddress(uint64(id))
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(id%16))
			val := make([]byte, 32)
			binary.BigEndian.PutUint64(val[0:8], uint64(id))
			binary.BigEndian.PutUint64(val[24:32], uint64(b*100+r))
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        uint64(r + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractStorage,
				Key:        slot[:],
				PrevExists: true,
				Prev:       val,
			})
		}
		endTx := tx
		if endTx < beginTx {
			endTx = beginTx
		}
		ranges = append(ranges, &rawdb.StateTxRange{
			BlockNum:   blk,
			BlockHash:  bhash,
			BeginTxNum: beginTx,
			EndTxNum:   endTx,
		})
		tx = endTx + 1
	}
	return changes, ranges, startTx, tx - 1
}

// writeLegalV6SegmentWithUnusedKeys builds a valid uncompressed V6 trio whose
// V6 dictionary contains legal zero-posting keys in both middle and trailing
// positions (KC-10).
func writeLegalV6SegmentWithUnusedKeys(t *testing.T, dir string, fromTxNum, toTxNum uint64, changes []*rawdb.StateDomainChange, txRanges []*rawdb.StateTxRange, extraUnusedKeys [][]byte) []SegmentRef {
	t.Helper()
	keySet := make(map[string]struct{})
	for _, c := range changes {
		keySet[string(stateDomainChangeBinaryAccessorKey(c))] = struct{}{}
	}
	for _, ek := range extraUnusedKeys {
		keySet[string(ek)] = struct{}{}
	}
	keyStrings := make([]string, 0, len(keySet))
	for k := range keySet {
		keyStrings = append(keyStrings, k)
	}
	sort.Strings(keyStrings)
	keyIDs := make(map[string]uint32, len(keyStrings))
	dictKeys := make([]stateDomainChangeBinaryAccessorV6Key, len(keyStrings))
	for i, k := range keyStrings {
		keyIDs[k] = uint32(i)
		dictKeys[i] = stateDomainChangeBinaryAccessorV6Key{key: []byte(k)}
	}

	var segBuf bytes.Buffer
	writeStateDomainChangeBinaryHeaderVersion(&segBuf, stateDomainChangeBinarySegmentMagic, fromTxNum, toTxNum, uint64(len(changes)), stateDomainChangeBinaryVersionV6)
	dictDigest := stateDomainChangeBinaryAccessorV6DictionaryDigest(dictKeys)
	if err := writeStateDomainChangeBinaryV6DictionaryCommitment(&segBuf, dictDigest); err != nil {
		t.Fatal(err)
	}
	if err := writeStateDomainChangeBinaryTxRangeTable(&segBuf, txRanges); err != nil {
		t.Fatal(err)
	}
	var index []stateDomainChangeBinaryTxOffset
	for i, c := range changes {
		k := stateDomainChangeBinaryAccessorKey(c)
		id := keyIDs[string(k)]
		payload, err := encodeStateDomainChangeRecordV6(c, id)
		if err != nil {
			t.Fatal(err)
		}
		off := uint64(segBuf.Len())
		writeUint32(&segBuf, uint32(len(payload)))
		segBuf.Write(payload)
		dictKeys[id].postings = append(dictKeys[id].postings, stateDomainChangeBinaryAccessorV6Posting{
			txNum:       c.TxNum,
			offset:      off,
			recordIndex: uint32(i),
		})
		if len(index) == 0 || index[len(index)-1].txNum != c.TxNum {
			index = append(index, stateDomainChangeBinaryTxOffset{txNum: c.TxNum, offset: off, recordIndex: uint64(i), count: 1})
		} else {
			index[len(index)-1].count++
		}
	}

	// Build V6 accessor containing all dictionary keys (including zero-posting ones).
	var postingBuf bytes.Buffer
	var postingRaw [stateDomainChangeBinaryAccessorV6PostingSize]byte
	for i := range dictKeys {
		dictKeys[i].postingOff = uint64(postingBuf.Len())
		for _, p := range dictKeys[i].postings {
			binary.BigEndian.PutUint64(postingRaw[:8], p.txNum)
			if err := putStateDomainChangeBinaryAccessorV5Offset(postingRaw[8:14], p.offset); err != nil {
				t.Fatal(err)
			}
			binary.BigEndian.PutUint32(postingRaw[14:18], p.recordIndex)
			postingBuf.Write(postingRaw[:])
		}
	}
	var blockBuf bytes.Buffer
	var blocks []stateDomainChangeBinaryAccessorV6Block
	for start := 0; start < len(dictKeys); start += stateDomainChangeBinaryAccessorV6BlockKeys {
		end := min(len(dictKeys), start+stateDomainChangeBinaryAccessorV6BlockKeys)
		raw, err := encodeStateDomainChangeBinaryAccessorV6KeyBlock(dictKeys[start:end])
		if err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, stateDomainChangeBinaryAccessorV6Block{
			firstKey: append([]byte(nil), dictKeys[start].key...),
			dataOff:  uint64(blockBuf.Len()),
			dataLen:  uint32(len(raw)) | stateDomainChangeBinaryAccessorV6StoredRaw,
			rawLen:   uint32(len(raw)),
			checksum: crc32.ChecksumIEEE(raw),
			keyCount: uint32(end - start),
		})
		blockBuf.Write(raw)
	}
	dirLen := uint64(len(blocks)) * 8
	for _, b := range blocks {
		dirLen += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	}
	var accBuf bytes.Buffer
	var accHdr [stateDomainChangeBinaryAccessorV6HeaderSize]byte
	copy(accHdr[:8], stateDomainChangeBinaryAccessorMagic[:])
	binary.BigEndian.PutUint32(accHdr[8:12], stateDomainChangeBinaryVersionV6)
	binary.BigEndian.PutUint64(accHdr[12:20], fromTxNum)
	binary.BigEndian.PutUint64(accHdr[20:28], toTxNum)
	binary.BigEndian.PutUint64(accHdr[28:36], uint64(len(changes)))
	binary.BigEndian.PutUint32(accHdr[36:40], stateDomainChangeBinaryAccessorV6BlockKeys)
	binary.BigEndian.PutUint64(accHdr[40:48], uint64(len(dictKeys)))
	binary.BigEndian.PutUint64(accHdr[48:56], uint64(len(blocks)))
	binary.BigEndian.PutUint64(accHdr[56:64], dirLen)
	binary.BigEndian.PutUint64(accHdr[64:72], uint64(blockBuf.Len()))
	copy(accHdr[72:104], dictDigest[:])
	binary.BigEndian.PutUint32(accHdr[104:108], crc32.ChecksumIEEE(accHdr[:104]))
	accBuf.Write(accHdr[:])
	keyDataBase := stateDomainChangeBinaryAccessorV6HeaderSize + dirLen
	entryOff := stateDomainChangeBinaryAccessorV6HeaderSize + uint64(len(blocks))*8
	for _, b := range blocks {
		writeUint64(&accBuf, entryOff)
		entryOff += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	}
	var tail [stateDomainChangeBinaryAccessorV6BlockTail]byte
	for _, b := range blocks {
		writeUint16(&accBuf, uint16(len(b.firstKey)))
		accBuf.Write(b.firstKey)
		binary.BigEndian.PutUint64(tail[0:8], keyDataBase+b.dataOff)
		binary.BigEndian.PutUint32(tail[8:12], b.dataLen)
		binary.BigEndian.PutUint32(tail[12:16], b.rawLen)
		binary.BigEndian.PutUint32(tail[16:20], b.checksum)
		binary.BigEndian.PutUint32(tail[20:24], b.keyCount)
		c := crc32.NewIEEE()
		_, _ = c.Write(b.firstKey)
		_, _ = c.Write(tail[:24])
		binary.BigEndian.PutUint32(tail[24:28], c.Sum32())
		accBuf.Write(tail[:])
	}
	accBuf.Write(blockBuf.Bytes())
	accBuf.Write(postingBuf.Bytes())

	indexData, err := encodeStateDomainChangeBinaryIndex(fromTxNum, toTxNum, index)
	if err != nil {
		t.Fatal(err)
	}
	segData := segBuf.Bytes()
	accData := accBuf.Bytes()

	hRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: fromTxNum, ToTxNum: toTxNum, AggregationSteps: 1, Path: filepath.ToSlash(stateDomainChangeHistorySegmentPath(fromTxNum, toTxNum))}
	setStateDomainChangeBinaryRefMetadata(&hRef, segData)
	hRef.Path = contentAddressedSnapshotPath(hRef.Path, hRef.Checksum)
	aRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: fromTxNum, ToTxNum: toTxNum, AggregationSteps: 1, Path: stateDomainChangeBinaryAccessorPath(hRef.Path)}
	setStateDomainChangeBinaryRefMetadata(&aRef, accData)
	iRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: fromTxNum, ToTxNum: toTxNum, AggregationSteps: 1, Path: stateDomainChangeBinaryIndexPath(hRef.Path)}
	setStateDomainChangeBinaryRefMetadata(&iRef, indexData)
	for _, item := range []struct {
		ref  SegmentRef
		data []byte
	}{{hRef, segData}, {aRef, accData}, {iRef, indexData}} {
		if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, item.ref.Path), item.data); err != nil {
			t.Fatal(err)
		}
	}
	return []SegmentRef{hRef, aRef, iRef}
}

// writeLegacyV1TrioForTest creates a genuine legacy V1 history trio with NO
// StateTxRange table (block identity lives only on individual V1 records).
func writeLegacyV1TrioForTest(t *testing.T, dir string, fromTxNum, toTxNum uint64, changes []*rawdb.StateDomainChange) []SegmentRef {
	t.Helper()
	var segBuf bytes.Buffer
	writeStateDomainChangeBinaryHeaderVersion(&segBuf, stateDomainChangeBinarySegmentMagic, fromTxNum, toTxNum, uint64(len(changes)), stateDomainChangeBinaryVersionV1)
	var index []stateDomainChangeBinaryTxOffset
	entries := make([]stateDomainChangeBinaryAccessorEntry, 0, len(changes))
	for i, c := range changes {
		payload, err := encodeStateDomainChangeRecord(c)
		if err != nil {
			t.Fatal(err)
		}
		off := uint64(segBuf.Len())
		writeUint32(&segBuf, uint32(len(payload)))
		segBuf.Write(payload)
		entries = append(entries, stateDomainChangeBinaryAccessorEntry{
			key:         stateDomainChangeBinaryAccessorKey(c),
			txNum:       c.TxNum,
			seq:         c.Seq,
			offset:      off,
			recordIndex: uint64(i),
		})
		if len(index) == 0 || index[len(index)-1].txNum != c.TxNum {
			index = append(index, stateDomainChangeBinaryTxOffset{txNum: c.TxNum, offset: off, recordIndex: uint64(i), count: 1})
		} else {
			index[len(index)-1].count++
		}
	}
	indexData, err := encodeStateDomainChangeBinaryIndex(fromTxNum, toTxNum, index)
	if err != nil {
		t.Fatal(err)
	}
	accData, err := encodeStateDomainChangeBinaryAccessorV3(fromTxNum, toTxNum, entries)
	if err != nil {
		t.Fatal(err)
	}
	segData := segBuf.Bytes()
	hRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: fromTxNum, ToTxNum: toTxNum, AggregationSteps: 1, Path: filepath.ToSlash(stateDomainChangeHistorySegmentPath(fromTxNum, toTxNum))}
	setStateDomainChangeBinaryRefMetadata(&hRef, segData)
	hRef.Path = contentAddressedSnapshotPath(hRef.Path, hRef.Checksum)
	iRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: fromTxNum, ToTxNum: toTxNum, AggregationSteps: 1, Path: stateDomainChangeBinaryIndexPath(hRef.Path)}
	setStateDomainChangeBinaryRefMetadata(&iRef, indexData)
	aRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: fromTxNum, ToTxNum: toTxNum, AggregationSteps: 1, Path: stateDomainChangeBinaryAccessorPath(hRef.Path)}
	setStateDomainChangeBinaryRefMetadata(&aRef, accData)
	for _, item := range []struct {
		ref  SegmentRef
		data []byte
	}{{hRef, segData}, {iRef, indexData}, {aRef, accData}} {
		if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, item.ref.Path), item.data); err != nil {
			t.Fatal(err)
		}
	}
	return []SegmentRef{hRef, iRef, aRef}
}

func TestHistoryKeyClusteredV7_AuditKC01_RejectsCorruptSourceChecksum(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	changes, _, fromTx, toTx := makeClusterableV7Changes(1, 10, 60, 8, 20)
	refs := writeV6StateDomainHistorySegmentForTest(t, dir, fromTx, toTx, changes)
	if _, err := NewAggregator(dir).Integrate(fromTx, toTx, refs); err != nil {
		t.Fatal(err)
	}

	var histRef SegmentRef
	for _, r := range refs {
		if r.Kind == SegmentHistory {
			histRef = r
		}
	}
	// Flip 1 bit inside the last Prev payload byte of the uncompressed V6 .seg:
	// framing, lengths, tx ordering, dictionary digest, and file size remain
	// structurally valid, so ONLY full source SHA-256 authentication catches it.
	segPath := filepath.Join(dir, histRef.Path)
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0x01
	if err := os.WriteFile(segPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{Workers: 1, MinSavingsPercent: 1})
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("KC-01: expected checksum failure on corrupted V6 Prev payload, got err=%v", err)
	}
	// Manifest must still point to original V6 segment (no V7 published).
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range m.Segments {
		if r.Kind == SegmentHistory && r.Path != histRef.Path {
			t.Fatalf("KC-01: corrupted upgrade altered active manifest history to %q", r.Path)
		}
	}
}

func TestHistoryKeyClusteredV7_AuditKC02_MixedV1AndV7PreservesBlockMetadata(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	changesV1, rangesV1, f1, t1 := makeClusterableV7Changes(1, 10, 12, 4, 10)
	v1Refs := writeLegacyV1TrioForTest(t, dir, f1, t1, changesV1)
	if _, err := NewAggregator(dir).Integrate(f1, t1, v1Refs); err != nil {
		t.Fatalf("integrate V1: %v", err)
	}

	changesV7, rangesV7, f2, t2 := makeClusterableV7Changes(13, t1+1, 12, 4, 10)
	segV7, accV7, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: f2, ToTxNum: t2, AggregationSteps: 1,
		Path: cfg.HistoryPath(f2, t2),
	}, changesV7, rangesV7)
	if err != nil {
		t.Fatalf("write V7: %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(f2, t2, []SegmentRef{segV7, accV7}); err != nil {
		t.Fatalf("integrate V7: %v", err)
	}

	res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       4,
		DeleteObsolete: true,
	})
	if err != nil || !res.Merged || res.SegmentsMerged != 2 {
		t.Fatalf("KC-02: mixed V1+V7 compaction failed: merged=%v count=%d err=%v", res.Merged, res.SegmentsMerged, err)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("KC-02: VerifyManifestFiles after V1+V7 merge: %v", err)
	}

	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	var mergedH SegmentRef
	for _, r := range m.Segments {
		if r.Kind == SegmentHistory {
			mergedH = r
		}
	}
	gotChanges, gotRanges, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, mergedH)
	if err != nil {
		t.Fatalf("KC-02: read merged V7 with V1 block hydration: %v", err)
	}
	wantRanges := append(append([]*rawdb.StateTxRange(nil), rangesV1...), rangesV7...)
	if len(gotRanges) != len(wantRanges) {
		t.Fatalf("KC-02: StateTxRange count=%d, want %d", len(gotRanges), len(wantRanges))
	}
	for i := range wantRanges {
		if *gotRanges[i] != *wantRanges[i] {
			t.Fatalf("KC-02: StateTxRange[%d] got %+v want %+v", i, *gotRanges[i], *wantRanges[i])
		}
	}
	wantChanges := append(append([]*rawdb.StateDomainChange(nil), changesV1...), changesV7...)
	assertStateDomainChangesSemanticEqual(t, gotChanges, wantChanges)
}

func TestHistoryKeyClusteredV7_AuditKC03_DuplicateTxSubSeqFailClosed(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		extraRecs int // > historyKeyClusteredInlineMaxRecords forces ETL spill
	}{
		{"inline", 10},
		{"etl-spill", historyKeyClusteredInlineMaxRecords + 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fromTx := uint64(100)
			toTx := fromTx + uint64(tc.extraRecs) + 10
			var bhash common.Hash
			bhash[0] = 0x33
			txRange := &rawdb.StateTxRange{BlockNum: 1, BlockHash: bhash, BeginTxNum: fromTx, EndTxNum: toTx}

			w, err := newHistoryKeyClusteredWriter(ctx, historyKeyClusteredWriterOptions{
				Dir:       dir,
				BaseName:  "dup-subseq",
				FromTxNum: fromTx,
				ToTxNum:   toTx,
			}, func(dst io.Writer) (uint64, error) {
				var raw [stateDomainChangeBinaryTxRangeSize]byte
				if err := putStateDomainChangeBinaryTxRangeEntry(&raw, txRange); err != nil {
					return 0, err
				}
				if _, err := dst.Write(raw[:]); err != nil {
					return 0, err
				}
				return 1, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			k0 := stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeV7TestAddress(1), Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x01},
			})
			k1 := stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeV7TestAddress(2), Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x02},
			})
			if bytes.Compare(k0, k1) > 0 {
				k0, k1 = k1, k0
			}
			// Key 0 gets txNum=fromTx with txSubSeq=0, plus extra unique txs.
			if err := w.BeginKey(k0); err != nil {
				t.Fatal(err)
			}
			for i := 0; i <= tc.extraRecs; i++ {
				if err := w.AddRecord(fromTx+uint64(i), 0, true, []byte{byte(i)}); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.EndKey(); err != nil {
				t.Fatal(err)
			}
			// Key 1 ALSO gets txNum=fromTx with duplicate txSubSeq=0!
			if err := w.BeginKey(k1); err != nil {
				t.Fatal(err)
			}
			if err := w.AddRecord(fromTx, 0, true, []byte{0xee}); err != nil {
				t.Fatal(err)
			}
			if err := w.EndKey(); err != nil {
				t.Fatal(err)
			}
			built, err := w.Finish()
			if err != nil {
				t.Fatal(err)
			}
			defer os.Remove(built.SegTmpPath)
			defer os.Remove(built.AccTmpPath)

			segF, err := os.Open(built.SegTmpPath)
			if err != nil {
				t.Fatal(err)
			}
			segSt, _ := segF.Stat()
			kc, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, segF, segSt, 2)
			if err != nil {
				t.Fatal(err)
			}
			defer kc.Close()

			accF, err := os.Open(built.AccTmpPath)
			if err != nil {
				t.Fatal(err)
			}
			accPages := newHistoryAccessorPages(ctx, accF, built.AccSize)
			defer accPages.Close()

			// Both companion verification and IterateChronological MUST reject
			// duplicate (txNum, txSubSeq=0) across distinct keys!
			if err := verifyHistoryKeyClusteredCompanionPair(ctx, kc, accPages, built.AccSize); err == nil {
				t.Fatalf("KC-03 (%s): verifyHistoryKeyClusteredCompanionPair accepted duplicate (txNum, txSubSeq)", tc.name)
			}
			iterErr := kc.IterateChronological(ctx, "", accPages, built.AccSize, fromTx, toTx, false, nil, func(_ *rawdb.StateDomainChange, _ uint32) (bool, error) {
				return true, nil
			})
			if iterErr == nil {
				t.Fatalf("KC-03 (%s): IterateChronological silently collapsed duplicate (txNum, txSubSeq)", tc.name)
			}
		})
	}
}

func TestHistoryKeyClusteredV7_AuditKC04_ShortNonFinalV13BlockFailsClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Build a V7+V13 segment with 540 distinct keys (> 512, so 2 V13 blocks).
	changes, ranges, fromTx, toTx := makeClusterableV7Changes(1, 10, 60, 10, 540)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatal(err)
	}

	// Mutate block 0's keyCount in the V13 directory from 512 -> 511 and
	// recompute that directory entry's CRC so ONLY the non-final block geometry
	// invariant is broken.
	accPath := filepath.Join(dir, accRef.Path)
	raw, err := os.ReadFile(accPath)
	if err != nil {
		t.Fatal(err)
	}
	blockCount := binary.BigEndian.Uint64(raw[48:56])
	if blockCount < 2 {
		t.Fatalf("expected >= 2 V13 blocks, got %d", blockCount)
	}
	entry0Off := binary.BigEndian.Uint64(raw[stateDomainChangeBinaryAccessorV7HeaderSize : stateDomainChangeBinaryAccessorV7HeaderSize+8])
	firstKeyLen := uint64(binary.BigEndian.Uint16(raw[entry0Off : entry0Off+2]))
	tailOff := entry0Off + 2 + firstKeyLen
	origCount := binary.BigEndian.Uint32(raw[tailOff+20 : tailOff+24])
	if origCount != stateDomainChangeBinaryAccessorV13BlockKeys {
		t.Fatalf("expected block 0 keyCount=%d, got %d", stateDomainChangeBinaryAccessorV13BlockKeys, origCount)
	}
	binary.BigEndian.PutUint32(raw[tailOff+20:tailOff+24], origCount-1)
	c := crc32.NewIEEE()
	_, _ = c.Write(raw[entry0Off+2 : tailOff])
	_, _ = c.Write(raw[tailOff : tailOff+24])
	binary.BigEndian.PutUint32(raw[tailOff+24:tailOff+28], c.Sum32())
	if err := os.WriteFile(accPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	accF, err := os.Open(accPath)
	if err != nil {
		t.Fatal(err)
	}
	defer accF.Close()
	if err := checkStateDomainChangeBinaryAccessorV13(ctx, accF, uint64(len(raw))); err == nil {
		t.Fatal("KC-04: checkStateDomainChangeBinaryAccessorV13 accepted short non-final V13 block")
	}
	segF, err := os.Open(filepath.Join(dir, segRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	segSt, _ := segF.Stat()
	kc, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, segF, segSt, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	if err := verifyHistoryKeyClusteredCompanionPair(ctx, kc, accF, uint64(len(raw))); err == nil {
		t.Fatal("KC-04: verifyHistoryKeyClusteredCompanionPair accepted short non-final V13 block")
	}
}

func TestHistoryKeyClusteredV7_AuditKC06_MigrateHistoryV7IdempotentOnMixedManifest(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Segment 1: already V7+V13.
	rows1, ranges1, f1, t1 := makeClusterableV7Changes(1, 10, 40, 6, 15)
	seg1, acc1, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: f1, ToTxNum: t1, AggregationSteps: 1,
		Path: cfg.HistoryPath(f1, t1),
	}, rows1, ranges1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(f1, t1, []SegmentRef{seg1, acc1}); err != nil {
		t.Fatal(err)
	}

	// Segment 2: current compressed V6+V12 self-indexed.
	f2, t2, _ := seedClusterableV6History(t, db, 41, t1+1, 40, 6)
	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)
	refs2, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f2, t2, cfg.HistoryPath(f2, t2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(f2, t2, refs2); err != nil {
		t.Fatal(err)
	}

	beforeManifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	res1, err := MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx, MaxTrios: 1})
	if err != nil {
		t.Fatalf("KC-06: MigrateHistoryV7 run 1 failed: %v", err)
	}
	if res1.AlreadyCurrent != 2 || res1.MigratedTrios != 0 || res1.RemainingTrios != 0 {
		t.Fatalf("KC-06: expected V7+V13 and current V6+V12 both classified current, got %+v", res1)
	}
	res2, err := MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx, MaxTrios: 1})
	if err != nil {
		t.Fatalf("KC-06: MigrateHistoryV7 run 2 failed: %v", err)
	}
	if res2.MigratedTrios != 0 || res2.AlreadyCurrent != 2 {
		t.Fatalf("KC-06: MigrateHistoryV7 not idempotent on run 2: %+v", res2)
	}
	afterManifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if afterManifest.Generation != beforeManifest.Generation {
		t.Fatalf("KC-06: manifest generation bumped %d -> %d despite already-current V7+V13", beforeManifest.Generation, afterManifest.Generation)
	}
}

func TestHistoryKeyClusteredV7_AuditKC07_RestoreV12IndexesSkipsV13(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Segment 1: V7+V13 self-indexed (must be skipped by RestoreV12IndexesContext).
	rows1, ranges1, f1, t1 := makeClusterableV7Changes(1, 10, 40, 6, 15)
	seg1, acc1, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: f1, ToTxNum: t1, AggregationSteps: 1,
		Path: cfg.HistoryPath(f1, t1),
	}, rows1, ranges1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(f1, t1, []SegmentRef{seg1, acc1}); err != nil {
		t.Fatal(err)
	}

	// Segment 2: V6+V12 self-indexed (must be restored with .idx).
	f2, t2, _ := seedClusterableV6History(t, db, 41, t1+1, 40, 6)
	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)
	refs2, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f2, t2, cfg.HistoryPath(f2, t2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(f2, t2, refs2); err != nil {
		t.Fatal(err)
	}

	dry, err := RestoreV12IndexesContext(ctx, dir, HistoryV12IndexRestoreOptions{DryRun: true})
	if err != nil {
		t.Fatalf("KC-07: dry-run restore-v12-indexes: %v", err)
	}
	if dry.EligibleSelfIndexed != 1 || dry.ClusteredV7Segments != 1 || dry.OtherSegments != 0 {
		t.Fatalf("KC-07: expected 1 V6+V12 candidate and 1 separately reported clusteredV7 pair, got %+v", dry)
	}
	applied, err := RestoreV12IndexesContext(ctx, dir, HistoryV12IndexRestoreOptions{})
	if err != nil {
		t.Fatalf("KC-07: apply restore-v12-indexes: %v", err)
	}
	if applied.Restored != 1 || applied.ClusteredV7Segments != 1 {
		t.Fatalf("KC-07: expected 1 restored V12 index and clusteredV7=1, got %+v", applied)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("KC-07: VerifyManifestFiles after restoring V12 index alongside V7+V13: %v", err)
	}
}

func TestHistoryKeyClusteredV7_AuditKC08_OfflineHistoryRepairPublicAPIsOnV7(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	changes, ranges, fromTx, toTx := makeClusterableV7Changes(1, 100, 30, 6, 20)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewAggregator(dir).Integrate(fromTx, toTx, []SegmentRef{segRef, accRef})
	if err != nil {
		t.Fatal(err)
	}

	// Repair middle blocks [10..20], leaving Left=[1..9] and Right=[21..30].
	repairFrom := ranges[9].BeginTxNum
	repairTo := ranges[19].EndTxNum
	plan, err := PlanOfflineHistoryRepair(m, repairFrom, repairTo)
	if err != nil {
		t.Fatalf("KC-08: PlanOfflineHistoryRepair on V7: %v", err)
	}
	if plan.Left == nil || plan.Right == nil {
		t.Fatalf("KC-08: expected non-nil Left and Right boundary slices, got left=%v right=%v", plan.Left, plan.Right)
	}
	parts, err := PlanOfflineHistoryRepairBoundaryBlockSlices(ctx, dir, plan.Left.SourceRefs, plan.Left.FromTxNum, plan.Left.ToTxNum, 4)
	if err != nil || len(parts) == 0 {
		t.Fatalf("KC-08: PlanOfflineHistoryRepairBoundaryBlockSlices on V7: parts=%v err=%v", parts, err)
	}
	copiedLeft, err := CopyStateHistoryReferenceTrioRangeContext(ctx, dir, plan.Left.SourceRefs, plan.Left.FromTxNum, plan.Left.ToTxNum, "history/state-domain-change-v7-left.seg", etl.Options{})
	if err != nil {
		t.Fatalf("KC-08: CopyStateHistoryReferenceTrioRangeContext(left) on V7: %v", err)
	}
	copiedRight, err := CopyStateHistoryReferenceTrioRangeContext(ctx, dir, plan.Right.SourceRefs, plan.Right.FromTxNum, plan.Right.ToTxNum, "history/state-domain-change-v7-right.seg", etl.Options{})
	if err != nil {
		t.Fatalf("KC-08: CopyStateHistoryReferenceTrioRangeContext(right) on V7: %v", err)
	}
	if len(copiedLeft) != 3 || len(copiedRight) != 3 {
		t.Fatalf("KC-08: expected 3-ref R1 trios for copied boundaries, got left=%d right=%d", len(copiedLeft), len(copiedRight))
	}
	// Verify copiedLeft contains the exact prefix rows.
	var wantLeft []*rawdb.StateDomainChange
	for _, c := range changes {
		if c.TxNum >= plan.Left.FromTxNum && c.TxNum <= plan.Left.ToTxNum {
			wantLeft = append(wantLeft, c)
		}
	}
	var leftHist SegmentRef
	for _, r := range copiedLeft {
		if r.Kind == SegmentHistory {
			leftHist = r
		}
	}
	gotLeft, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, leftHist)
	if err != nil {
		t.Fatalf("KC-08: read copied left R1: %v", err)
	}
	assertStateDomainChangesSemanticEqual(t, gotLeft, wantLeft)
}

func TestHistoryKeyClusteredV7_AuditKC09_ReferenceContainerCompactionAdmitsV7(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Seg 1: R1 reference container trio (via CopyStateHistoryReferenceTrioRangeContext).
	rows1, ranges1, f1, t1 := makeClusterableV7Changes(1, 10, 15, 6, 15)
	v6Seed := writeV6StateDomainHistorySegmentForTest(t, dir, f1, t1, rows1)
	r1Refs, err := CopyStateHistoryReferenceTrioRangeContext(ctx, dir, v6Seed, f1, t1, "history/state-domain-change-seed-r1.seg", etl.Options{})
	if err != nil {
		t.Fatalf("KC-09: create R1 source: %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(f1, t1, r1Refs); err != nil {
		t.Fatal(err)
	}

	// Seg 2: V7+V13 segment.
	rows2, ranges2, f2, t2 := makeClusterableV7Changes(16, t1+1, 15, 6, 15)
	seg2, acc2, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: f2, ToTxNum: t2, AggregationSteps: 1,
		Path: cfg.HistoryPath(f2, t2),
	}, rows2, ranges2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(f2, t2, []SegmentRef{seg2, acc2}); err != nil {
		t.Fatal(err)
	}
	_ = ranges1

	// Compaction with ReferenceContainer: true MUST admit mixed R1+V7 and output V7+V13.
	res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:           4,
		DeleteObsolete:     true,
		ReferenceContainer: true,
	})
	if err != nil || !res.Merged || res.SegmentsMerged != 2 {
		t.Fatalf("KC-09: reference-container compaction of R1+V7 failed: merged=%v count=%d err=%v", res.Merged, res.SegmentsMerged, err)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("KC-09: VerifyManifestFiles after R1+V7 compaction: %v", err)
	}
	m, _ := LoadProductionManifest(dir)
	var mergedH SegmentRef
	for _, r := range m.Segments {
		if r.Kind == SegmentHistory {
			mergedH = r
		}
	}
	magic, _, err := probeHistorySegmentMagic(dir, mergedH)
	if err != nil || magic != historyKeyClusteredSegmentMagic {
		t.Fatalf("KC-09: expected V7 output magic, got %q err=%v", magic[:], err)
	}
	got, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, mergedH)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]*rawdb.StateDomainChange(nil), rows1...), rows2...)
	assertStateDomainChangesSemanticEqual(t, got, want)
}

func TestHistoryKeyClusteredV7_AuditKC10_UnusedV6DictionaryKeysUpgradeAndCompact(t *testing.T) {
	ctx := context.Background()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	unusedMid := stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeV7TestAddress(500), Generation: 1, Domain: kvdomains.ContractStorage, Key: bytes.Repeat([]byte{0x55}, 32),
	})
	var maxOwner common.Address
	for i := range maxOwner {
		maxOwner[i] = 0xff
	}
	unusedTail := stateDomainChangeBinaryAccessorKey(&rawdb.StateDomainChange{
		FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: maxOwner, Generation: 99, Domain: kvdomains.ContractStorage, Key: bytes.Repeat([]byte{0xff}, 32),
	})

	// Part A: UpgradeHistoryV7Context on legal V6 with middle + trailing unused dictionary keys.
	t.Run("Upgrade", func(t *testing.T) {
		dir := t.TempDir()
		changes, ranges, f1, t1 := makeClusterableV7Changes(1, 10, 60, 8, 12)
		refs := writeLegalV6SegmentWithUnusedKeys(t, dir, f1, t1, changes, ranges, [][]byte{unusedMid, unusedTail})
		if _, err := NewAggregator(dir).Integrate(f1, t1, refs); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
			t.Fatalf("KC-10: legal V6 fixture failed pre-upgrade verify: %v", err)
		}
		res, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{Workers: 1, MinSavingsPercent: 1})
		if err != nil {
			t.Fatalf("KC-10: UpgradeHistoryV7Context failed on unused V6 dictionary keys: %v", err)
		}
		if res.Upgraded != 1 {
			t.Fatalf("KC-10: expected Upgraded=1, got %+v", res)
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
			t.Fatalf("KC-10: VerifyManifestFiles after upgrade: %v", err)
		}
		m, _ := LoadProductionManifest(dir)
		var hRef SegmentRef
		for _, r := range m.Segments {
			if r.Kind == SegmentHistory {
				hRef = r
			}
		}
		got, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, hRef)
		if err != nil {
			t.Fatal(err)
		}
		assertStateDomainChangesSemanticEqual(t, got, changes)
	})

	// Part B: Mixed compaction of legal V6 (with unused dictionary keys) + V7.
	t.Run("MixedCompaction", func(t *testing.T) {
		dir := t.TempDir()
		rows1, ranges1, f1, t1 := makeClusterableV7Changes(1, 10, 20, 6, 12)
		v6Refs := writeLegalV6SegmentWithUnusedKeys(t, dir, f1, t1, rows1, ranges1, [][]byte{unusedMid, unusedTail})
		if _, err := NewAggregator(dir).Integrate(f1, t1, v6Refs); err != nil {
			t.Fatal(err)
		}
		rows2, ranges2, f2, t2 := makeClusterableV7Changes(21, t1+1, 20, 6, 12)
		seg2, acc2, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f2, ToTxNum: t2, AggregationSteps: 1,
			Path: cfg.HistoryPath(f2, t2),
		}, rows2, ranges2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dir).Integrate(f2, t2, []SegmentRef{seg2, acc2}); err != nil {
			t.Fatal(err)
		}
		res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
			MaxSteps:       4,
			DeleteObsolete: true,
		})
		if err != nil || !res.Merged || res.SegmentsMerged != 2 {
			t.Fatalf("KC-10: mixed compaction with unused V6 keys failed: merged=%v err=%v", res.Merged, err)
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
			t.Fatalf("KC-10: VerifyManifestFiles after mixed compaction: %v", err)
		}
		m, _ := LoadProductionManifest(dir)
		var hRef SegmentRef
		for _, r := range m.Segments {
			if r.Kind == SegmentHistory {
				hRef = r
			}
		}
		got, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, hRef)
		if err != nil {
			t.Fatal(err)
		}
		want := append(append([]*rawdb.StateDomainChange(nil), rows1...), rows2...)
		assertStateDomainChangesSemanticEqual(t, got, want)
	})
}

func TestHistoryKeyClusteredV7_AuditKC11AndKC12_BatchCursorAndCacheCharge(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// 1,200 distinct keys => 3 V13 blocks (512 + 512 + 176) to exercise the
	// KC-11 single-block cursor across block transitions.
	changes, ranges, fromTx, toTx := makeClusterableV7Changes(1, 10, 120, 12, 1200)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatal(err)
	}

	// Build sorted query key list containing all 1,200 distinct keys + missing probes.
	keySet := make(map[string]struct{})
	for _, c := range changes {
		keySet[string(stateDomainChangeBinaryAccessorKey(c))] = struct{}{}
	}
	var keys [][]byte
	for k := range keySet {
		keys = append(keys, []byte(k))
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })

	accF, err := os.Open(filepath.Join(dir, accRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	defer accF.Close()
	accStat, _ := accF.Stat()
	segReader, _, segSize, err := openStateDomainChangeBinarySegmentReader(dir, segRef)
	if err != nil {
		t.Fatal(err)
	}
	defer segReader.Close()

	var matched int
	err = iterateHistoryKeyClusteredByAccessorKeysLazyContext(ctx, func() (io.ReaderAt, uint64, error) {
		return segReader, segSize, nil
	}, accF, uint64(accStat.Size()), keys, fromTx, toTx, func(_ []byte, c *rawdb.StateDomainChange) (bool, error) {
		matched++
		return true, nil
	})
	if err != nil {
		t.Fatalf("KC-11: batch lookup across 1200 keys failed: %v", err)
	}
	if matched != len(changes) {
		t.Fatalf("KC-11: matched=%d want %d", matched, len(changes))
	}

	// KC-12: Verify V7 reader charge reflects actual page directory capacity.
	kc := unwrapHistoryKeyClusteredSegmentReader(segReader)
	if kc == nil {
		t.Fatal("KC-12: unwrapHistoryKeyClusteredSegmentReader returned nil")
	}
	wantShared := cap(kc.pages)*int(unsafe.Sizeof(historyKeyClusteredPageDirEntry{})) + (64 << 10)
	// Simulate a mainnet-scale 15,000-page directory on a copy with shared cache
	// attached to verify charge scales well above the old 128 KiB flat underestimate.
	sharedPool := newCompressedBlockSharedCache(1 << 20)
	bigKC := &historyKeyClusteredSegmentReader{
		pages:        make([]historyKeyClusteredPageDirEntry, 15000),
		sharedBlocks: sharedPool,
	}
	bigSharedCharge := bigKC.metadataChargeBytes()
	if bigSharedCharge <= 128<<10 {
		t.Fatalf("KC-12: 15,000-page V7 reader charged only %d bytes (must scale with page dir)", bigSharedCharge)
	}
	unshared := kc.metadataChargeBytes()
	kc.attachSharedBlockCache(sharedPool)
	gotShared := kc.metadataChargeBytes()
	if gotShared != wantShared {
		t.Fatalf("KC-12: shared metadataChargeBytes=%d want %d", gotShared, wantShared)
	}
	if unshared <= wantShared {
		t.Fatalf("KC-12: unshared charge %d should include private LRU above shared %d", unshared, wantShared)
	}
}

func TestHistoryKeyClusteredV7_AuditKC05AndKC13_StagingSinglePassAndRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Build a clusterable V6 segment covering 3 full staging buckets
	// (buckets 1, 2, 3 => blocks 1024..4095, 3072 blocks).
	const numBuckets = 3
	const totalBlocks = numBuckets * int(rawdb.StateHistoryChunkBucketBlocks)
	changes, ranges, fromTx, toTx := makeClusterableV7Changes(rawdb.StateHistoryChunkBucketBlocks, 10000, totalBlocks, 2, 30)
	v6Refs := writeV6StateDomainHistorySegmentForTest(t, dir, fromTx, toTx, changes)
	v6Manifest, err := NewAggregator(dir).Integrate(fromTx, toTx, v6Refs)
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	hot, err := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer hot.Close()
	stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Close()
	manager, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
		Version: 1, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{2}, TargetID: [32]byte{3},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := manager.InitializeOfflineSourceRoutes(ctx, 1, 1, numBuckets); err != nil {
		t.Fatal(err)
	}
	for _, r := range ranges {
		if err := rawdb.WriteStateTxRange(hot, r.BlockNum, r.BlockHash, r.BeginTxNum, r.EndTxNum); err != nil {
			t.Fatal(err)
		}
	}

	// Certify cold bindings for all 3 buckets against the V6 segment.
	bucketBlocks := make([][]rawdb.HistoryStagingBlockProof, numBuckets)
	mask := make([]bool, int(rawdb.StateHistoryChunkBucketBlocks))
	for i := range mask {
		mask[i] = true
	}
	for b := 0; b < numBuckets; b++ {
		start := b * int(rawdb.StateHistoryChunkBucketBlocks)
		end := start + int(rawdb.StateHistoryChunkBucketBlocks)
		blocks := make([]rawdb.HistoryStagingBlockProof, int(rawdb.StateHistoryChunkBucketBlocks))
		for i, r := range ranges[start:end] {
			blocks[i] = rawdb.HistoryStagingBlockProof{
				Number: r.BlockNum, Hash: r.BlockHash, BeginTxNum: r.BeginTxNum, EndTxNum: r.EndTxNum,
			}
		}
		bucketBlocks[b] = blocks
		spans, err := BuildHistoryStagingColdSpans(ctx, dir, v6Manifest, blocks, mask)
		if err != nil {
			t.Fatalf("certify bucket %d spans: %v", b+1, err)
		}
		binding := rawdb.HistoryStagingColdBinding{
			Version: 1, Bucket: uint64(b + 1), Epoch: 1, BindingEpoch: 1, ManifestEpoch: v6Manifest.Generation, Spans: spans,
		}
		if err := manager.CertifyColdRange(ctx, binding, func() error {
			return VerifyHistoryStagingColdBinding(ctx, dir, v6Manifest, binding, blocks)
		}); err != nil {
			t.Fatalf("CertifyColdRange bucket %d: %v", b+1, err)
		}
	}

	if err := BindHistoryStagingColdRetention(dir, manager); err != nil {
		t.Fatalf("BindHistoryStagingColdRetention: %v", err)
	}
	t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

	// 1. KC-13: Upgrade V6 -> V7+V13 with 3 certified staging buckets bound.
	//    Precomputation runs in ONE single pass outside locks and rebinds all 3 buckets.
	res, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{Workers: 1, MinSavingsPercent: 1})
	if err != nil {
		t.Fatalf("KC-13: UpgradeHistoryV7Context with bound staging failed: %v", err)
	}
	if res.Upgraded != 1 || res.BytesSaved <= 0 {
		t.Fatalf("KC-13: expected 1 upgraded segment with savings, got %+v", res)
	}
	bound, ok := historyStagingRetentionFor(dir)
	if !ok || !bound.isReady() {
		t.Fatalf("KC-13: expected staging binding ready after V7 upgrade, ok=%v", ok)
	}
	postManifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	for b := 0; b < numBuckets; b++ {
		rebound, present, err := manager.ReadColdBindingAt(1, uint64(b+1))
		if err != nil || !present {
			t.Fatalf("KC-13: missing rebound binding for bucket %d: present=%v err=%v", b+1, present, err)
		}
		if rebound.BindingEpoch != 2 {
			t.Fatalf("KC-13: bucket %d BindingEpoch=%d want 2", b+1, rebound.BindingEpoch)
		}
		// Verify uncached full semantic proof matches bit-for-bit!
		if err := VerifyHistoryStagingColdBinding(ctx, dir, postManifest, rebound, bucketBlocks[b]); err != nil {
			t.Fatalf("KC-13: uncached VerifyHistoryStagingColdBinding failed on rebound bucket %d: %v", b+1, err)
		}
	}

	// 2. KC-13 direct single-pass scan count check: simulate a fresh rebind of
	//    all 3 buckets onto the V7+V13 segment through reconcileHistoryStagingColdDependencies
	//    and verify that ONLY 1 single-pass V7 scan runs across all 3 buckets (6 proofs)!
	v7Cache := newHistoryStagingV7PrecomputedCache(dir)
	var oldH, oldI, oldA SegmentRef
	for _, r := range v6Refs {
		switch r.Kind {
		case SegmentHistory:
			oldH = r
		case SegmentInverted:
			oldI = r
		case SegmentAccessor:
			oldA = r
		}
	}
	// Certify a fresh staging manager pointing to old V6 IDs, then reconcile onto postManifest.
	root2 := t.TempDir()
	hot2, _ := rawdb.NewPebbleDB(filepath.Join(root2, "hot"), 16, 16)
	defer hot2.Close()
	stage2, _ := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root2, "stage"), 16, 16, false)
	defer stage2.Close()
	mgr2, err := rawdb.NewHistoryStagingManager(hot2, stage2, rawdb.HistoryStagingIdentity{
		Version: 1, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{4}, TargetID: [32]byte{5},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr2.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mgr2.InitializeOfflineSourceRoutes(ctx, 1, 1, numBuckets); err != nil {
		t.Fatal(err)
	}
	for _, r := range ranges {
		if err := rawdb.WriteStateTxRange(hot2, r.BlockNum, r.BlockHash, r.BeginTxNum, r.EndTxNum); err != nil {
			t.Fatal(err)
		}
	}
	oldID, _ := historyStagingTrioID([3]SegmentRef{oldH, oldI, oldA})
	for b := 0; b < numBuckets; b++ {
		rb, _, _ := manager.ReadColdBindingAt(1, uint64(b+1))
		// Reuse the exact proven semantic hashes under the old V6 ContentID.
		oldSpans := append([]rawdb.HistoryStagingColdSpan(nil), rb.Spans...)
		for i := range oldSpans {
			oldSpans[i].ContentID = oldID
		}
		bOld := rawdb.HistoryStagingColdBinding{
			Version: 1, Bucket: uint64(b + 1), Epoch: 1, BindingEpoch: 1, ManifestEpoch: v6Manifest.Generation, Spans: oldSpans,
		}
		if err := mgr2.CertifyColdRange(ctx, bOld, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	reconcileCtx := withHistoryStagingV7PrecomputedCache(ctx, v7Cache)
	prevInline := testHistoryStagingV7PrecomputeInlineLimit
	testHistoryStagingV7PrecomputeInlineLimit = 64 // force real ETL spill in KC-13 single-pass precompute!
	defer func() { testHistoryStagingV7PrecomputeInlineLimit = prevInline }()
	if err := reconcileHistoryStagingColdDependencies(reconcileCtx, dir, postManifest, mgr2); err != nil {
		t.Fatalf("KC-13: reconcileHistoryStagingColdDependencies onto V7 (ETL-spilled) failed: %v", err)
	}
	if v7Cache.scans != 1 {
		t.Fatalf("KC-13: expected exactly 1 single-pass V7 batch scan across %d buckets, got %d", numBuckets, v7Cache.scans)
	}
	// Verify global trio eviction cap on historyStagingV7PrecomputedCache.
	capCache := newHistoryStagingV7PrecomputedCache(dir)
	for i := 0; i < historyStagingV7PrecomputedMaxTrios+5; i++ {
		var fakeID [32]byte
		binary.BigEndian.PutUint64(fakeID[:8], uint64(i+1))
		capCache.put(&historyStagingV7PrecomputedTrio{id: fakeID})
	}
	if len(capCache.trios) != historyStagingV7PrecomputedMaxTrios {
		t.Fatalf("KC-13: precomputed cache retained %d trios, want cap %d", len(capCache.trios), historyStagingV7PrecomputedMaxTrios)
	}

	// 3. KC-05: Simulate an earlier post-rename sync/rebind interruption leaving
	//    bound.ready == false while zero eligible V6 segments remain on disk.
	//    Retrying UpgradeHistoryV7Context MUST reconcile and restore ready == true!
	bound.mu.Lock()
	bound.setReadyLocked(false)
	bound.mu.Unlock()
	retryRes, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{Workers: 1, MinSavingsPercent: 1})
	if err != nil {
		t.Fatalf("KC-05: already-current retry failed to reconcile staging: %v", err)
	}
	if retryRes.AlreadyV7 != 1 || retryRes.EligibleV6 != 0 {
		t.Fatalf("KC-05: unexpected retry result: %+v", retryRes)
	}
	if !bound.isReady() {
		t.Fatal("KC-05: staging binding remained unready after already-current V7 upgrade retry")
	}
}

func TestHistoryKeyClusteredV7_AuditKC15_RestoreFromReadOnlySnapshotDir(t *testing.T) {
	ctx := context.Background()
	snapDir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Build > historyKeyClusteredInlineMaxRecords records so IterateChronological
	// MUST spill to ETL (exercising RestoreETLOptions.TempDir propagation).
	changes, ranges, fromTx, toTx := makeClusterableV7Changes(1, 100, 600, 8, 50)
	if len(changes) <= historyKeyClusteredInlineMaxRecords {
		t.Fatalf("expected > %d records to trigger spill, got %d", historyKeyClusteredInlineMaxRecords, len(changes))
	}
	segRef, accRef, err := writeHistoryKeyClusteredFiles(snapDir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(snapDir).Integrate(fromTx, toTx, []SegmentRef{segRef, accRef}); err != nil {
		t.Fatal(err)
	}

	// Lock snapshot directory read-only so any write to <snapDir>/etl fails!
	histSubDir := filepath.Join(snapDir, "history")
	if err := os.Chmod(histSubDir, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(snapDir, 0o555); err != nil {
		_ = os.Chmod(histSubDir, 0o755)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(snapDir, 0o755)
		_ = os.Chmod(histSubDir, 0o755)
	})

	writableScratch := t.TempDir()
	targetDB := rawdb.NewMemoryDatabase()
	defer targetDB.Close()

	mgr, err := OpenManager(snapDir)
	if err != nil {
		t.Fatalf("KC-15: OpenManager on read-only snapshot dir failed: %v", err)
	}
	defer mgr.Close()
	stats, err := mgr.RestoreStateDomainHistoryWithOptions(targetDB, fromTx, toTx, RestoreETLOptions{
		TempDir:     writableScratch,
		BufferLimit: 64 << 10,
	})
	if err != nil {
		t.Fatalf("KC-15: restore from read-only snapshot dir failed: %v", err)
	}
	if stats.ChangesRestored != uint64(len(changes)) {
		t.Fatalf("KC-15: restored %d history rows, want %d", stats.ChangesRestored, len(changes))
	}
	if stats.TxRangesRestored != uint64(len(ranges)) {
		t.Fatalf("KC-15: restored %d tx ranges, want %d", stats.TxRangesRestored, len(ranges))
	}
	_ = ctx
}

func TestHistoryKeyClusteredV7_AuditKC16_BusyProofRangeFiltersBeforeMaxSegments(t *testing.T) {
	ctx := context.Background()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// segSmall (smaller) + segBig (larger, ranked first by largest-first sort).
	fSmall, tSmall, _ := seedClusterableV6History(t, db, 1, 10, 60, 8)
	fBig, tBig, _ := seedClusterableV6History(t, db, 61, tSmall+1, 180, 10)
	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)
	refsSmall, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fSmall, tSmall, cfg.HistoryPath(fSmall, tSmall))
	if err != nil {
		t.Fatal(err)
	}
	refsBig, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fBig, tBig, cfg.HistoryPath(fBig, tBig))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(fSmall, tSmall, refsSmall); err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(fBig, tBig, refsBig); err != nil {
		t.Fatal(err)
	}

	// Hold an active proof range on the LARGEST segment.
	releaseProof, claimed, err := claimHistoryProofRange(dir, fBig, tBig, false)
	if err != nil || !claimed {
		t.Fatalf("claimHistoryProofRange: claimed=%v err=%v", claimed, err)
	}
	defer releaseProof()

	// With MaxSegments=1, UpgradeHistoryV7Context MUST filter out the busy
	// largest segment BEFORE slicing MaxSegments and upgrade segSmall instead!
	res, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{
		Workers:           1,
		MaxSegments:       1,
		MinSavingsPercent: 1,
	})
	if err != nil {
		t.Fatalf("KC-16: UpgradeHistoryV7Context failed: %v", err)
	}
	if res.Deferred != 1 || res.Upgraded != 1 || res.LastFromTxNum != fSmall || res.LastToTxNum != tSmall {
		t.Fatalf("KC-16: expected segBig deferred and segSmall upgraded, got %+v", res)
	}
}

func TestHistoryKeyClusteredV7_SecondPassAuditRegressions(t *testing.T) {
	ctx := context.Background()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// 1. KC-02: Overlapping reconstructed V1 block ranges MUST fail closed before publication.
	t.Run("KC02_OverlappingV1RangesRejected", func(t *testing.T) {
		dir := t.TempDir()
		owner := makeV7TestAddress(1)
		var b1, b2 common.Hash
		b1[0], b2[0] = 0x11, 0x22
		badV1 := []*rawdb.StateDomainChange{
			{BlockNum: 1, BlockHash: b1, TxNum: 10, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{1}, PrevExists: true, Prev: []byte{1}},
			{BlockNum: 2, BlockHash: b2, TxNum: 11, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{2}, PrevExists: true, Prev: []byte{2}},
			{BlockNum: 1, BlockHash: b1, TxNum: 12, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{3}, PrevExists: true, Prev: []byte{3}},
		}
		v1Refs := writeLegacyV1TrioForTest(t, dir, 10, 12, badV1)
		if _, err := NewAggregator(dir).Integrate(10, 12, v1Refs); err != nil {
			t.Fatal(err)
		}
		rows2, ranges2, f2, t2 := makeClusterableV7Changes(3, 13, 4, 2, 4)
		seg2, acc2, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f2, ToTxNum: t2, AggregationSteps: 1, Path: cfg.HistoryPath(f2, t2),
		}, rows2, ranges2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dir).Integrate(f2, t2, []SegmentRef{seg2, acc2}); err != nil {
			t.Fatal(err)
		}
		if _, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MaxSteps: 4}); err == nil {
			t.Fatal("KC-02: mixed V1+V7 compaction accepted overlapping reconstructed V1 block ranges [10..12] and [11..11]")
		}
	})

	// 2. KC-09: Large mixed R1(10K) + V7(300K > 262,144 R1 chunk ceiling) MUST be admitted as streaming clustered output.
	t.Run("KC09_LargeMixedR1AndV7Admitted", func(t *testing.T) {
		inputs := []historyReferenceCompactionInputBudget{
			{HasReference: true, Records: 10_000, LogicalBytes: 1 << 20, ChunksUpper: 100, SpansUpper: 10_000, RawUpper: 1 << 20},
			{HasKeyClustered: true, Records: 300_000, LogicalBytes: 30 << 20},
		}
		budget := estimateHistoryReferenceCompactionBudget(inputs)
		if !budget.HasKeyClustered || budget.Deferred {
			t.Fatalf("KC-09: large R1+V7(300K) wrongly deferred: %+v", budget)
		}
		cands := []historyCompactionCandidate{
			{history: SegmentRef{FromTxNum: 1, ToTxNum: 100, AggregationSteps: 1, Path: "a.seg"}},
			{history: SegmentRef{FromTxNum: 101, ToTxNum: 200, AggregationSteps: 1, Path: "b.seg"}},
		}
		sel, ok, err := selectReferenceBudgetedHistoryCompactionRun(ctx, cands, 2, 4, func(c historyCompactionCandidate) (historyReferenceCompactionInputBudget, error) {
			if c.history.Path == "a.seg" {
				return inputs[0], nil
			}
			return inputs[1], nil
		})
		if err != nil || !ok || sel.outputMode != historyCompactionOutputStreaming || len(sel.candidates) != 2 {
			t.Fatalf("KC-09: selectReferenceBudgetedHistoryCompactionRun(R1+V7 300K) got ok=%v mode=%v len=%d err=%v", ok, sel.outputMode, len(sel.candidates), err)
		}
	})

	// 3. KC-12: Oversized V7 pages (>256 KiB) MUST never exceed private LRU cacheMaxBytes.
	t.Run("KC12_PrivateLRUByteCeiling", func(t *testing.T) {
		dir := t.TempDir()
		// Create 2 distinct keys, each with a single 350 KiB Prev payload so
		// each page exceeds historyKeyClusteredPageTargetBytes (256 KiB).
		var bhash common.Hash
		bhash[0] = 0x12
		bigPrev := bytes.Repeat([]byte{0x7c}, 350<<10)
		changes := []*rawdb.StateDomainChange{
			{BlockNum: 1, BlockHash: bhash, TxNum: 10, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeV7TestAddress(1), Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x01}, PrevExists: true, Prev: bigPrev},
			{BlockNum: 1, BlockHash: bhash, TxNum: 11, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeV7TestAddress(2), Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x02}, PrevExists: true, Prev: bigPrev},
		}
		ranges := []*rawdb.StateTxRange{{BlockNum: 1, BlockHash: bhash, BeginTxNum: 10, EndTxNum: 11}}
		segRef, _, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 10, ToTxNum: 11, AggregationSteps: 1, Path: cfg.HistoryPath(10, 11),
		}, changes, ranges)
		if err != nil {
			t.Fatal(err)
		}
		// cacheLimit=1 => cacheMaxBytes=256 KiB; 350 KiB page must NOT be retained.
		f1, _ := os.Open(filepath.Join(dir, segRef.Path))
		st1, _ := f1.Stat()
		kc1, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, f1, st1, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer kc1.Close()
		if _, err := kc1.readPageRaw(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if kc1.cacheBytes > kc1.cacheMaxBytes || kc1.cacheBytes != 0 {
			t.Fatalf("KC-12: oversized 350KiB page retained in 256KiB private LRU (cacheBytes=%d max=%d)", kc1.cacheBytes, kc1.cacheMaxBytes)
		}
		// cacheLimit=2 => cacheMaxBytes=512 KiB; reading page 0 (350 KiB) then
		// page 1 (350 KiB) must evict page 0 so cacheBytes stays <= 512 KiB.
		f2, _ := os.Open(filepath.Join(dir, segRef.Path))
		st2, _ := f2.Stat()
		kc2, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, f2, st2, 2)
		if err != nil {
			t.Fatal(err)
		}
		defer kc2.Close()
		if len(kc2.pages) < 2 {
			t.Fatalf("KC-12: expected >= 2 oversized pages, got %d", len(kc2.pages))
		}
		if _, err := kc2.readPageRaw(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := kc2.readPageRaw(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if kc2.cacheBytes > kc2.cacheMaxBytes || kc2.cacheLRU.Len() != 1 {
			t.Fatalf("KC-12: private LRU exceeded byte ceiling: bytes=%d max=%d len=%d", kc2.cacheBytes, kc2.cacheMaxBytes, kc2.cacheLRU.Len())
		}
	})

	// 4. NEW-02: VerifyLoadedManifestFiles propagates VerifyManifestOptions.ETL
	//    on a read-only snapshot dir and InspectStateDomainHistoryVerificationContext
	//    accounts for V13 scratch.
	t.Run("NEW02_OfflineVerifyScratchAndETLPropagation", func(t *testing.T) {
		snapDir := t.TempDir()
		changes, ranges, f, to := makeClusterableV7Changes(1, 10, 40, 6, 15)
		segRef, accRef, err := writeHistoryKeyClusteredFiles(snapDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f, ToTxNum: to, AggregationSteps: 1, Path: cfg.HistoryPath(f, to),
		}, changes, ranges)
		if err != nil {
			t.Fatal(err)
		}
		m, err := NewAggregator(snapDir).Integrate(f, to, []SegmentRef{segRef, accRef})
		if err != nil {
			t.Fatal(err)
		}
		needed, err := InspectStateDomainHistoryVerificationContext(ctx, snapDir, m.Segments)
		if err != nil || needed < 1<<20 {
			t.Fatalf("NEW-02: InspectStateDomainHistoryVerificationContext got %d err=%v", needed, err)
		}
		// Lock snapDir read-only and run VerifyLoadedManifestFiles with explicit ETL TempDir.
		histSub := filepath.Join(snapDir, "history")
		_ = os.Chmod(histSub, 0o555)
		_ = os.Chmod(snapDir, 0o555)
		t.Cleanup(func() {
			_ = os.Chmod(snapDir, 0o755)
			_ = os.Chmod(histSub, 0o755)
		})
		if _, err := VerifyLoadedManifestFiles(snapDir, m, VerifyManifestOptions{
			Context: ctx, RequireRegistered: true, RequireChecksums: true,
			ETL: RestoreETLOptions{TempDir: t.TempDir(), BufferLimit: 1 << 20},
		}); err != nil {
			t.Fatalf("NEW-02: VerifyLoadedManifestFiles on read-only dir with ETL TempDir failed: %v", err)
		}
	})

	// 5. NEW-04: Substantive authentication/verification failures during V7
	//    staging precompute MUST be propagated before publication, not swallowed.
	t.Run("NEW04_PrecomputePropagatesSubstantiveErrors", func(t *testing.T) {
		dir := t.TempDir()
		const totalBlocks = int(rawdb.StateHistoryChunkBucketBlocks)
		changes, ranges, f, to := makeClusterableV7Changes(rawdb.StateHistoryChunkBucketBlocks, 20000, totalBlocks, 2, 20)
		v6Refs := writeV6StateDomainHistorySegmentForTest(t, dir, f, to, changes)
		v6Manifest, err := NewAggregator(dir).Integrate(f, to, v6Refs)
		if err != nil {
			t.Fatal(err)
		}
		root := t.TempDir()
		hot, _ := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
		defer hot.Close()
		stage, _ := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
		defer stage.Close()
		mgr, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: 1, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{8}, TargetID: [32]byte{9},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := mgr.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := mgr.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
			t.Fatal(err)
		}
		blocks := make([]rawdb.HistoryStagingBlockProof, len(ranges))
		mask := make([]bool, len(ranges))
		for i, r := range ranges {
			if err := rawdb.WriteStateTxRange(hot, r.BlockNum, r.BlockHash, r.BeginTxNum, r.EndTxNum); err != nil {
				t.Fatal(err)
			}
			blocks[i] = rawdb.HistoryStagingBlockProof{Number: r.BlockNum, Hash: r.BlockHash, BeginTxNum: r.BeginTxNum, EndTxNum: r.EndTxNum}
			mask[i] = true
		}
		spans, err := BuildHistoryStagingColdSpans(ctx, dir, v6Manifest, blocks, mask)
		if err != nil {
			t.Fatal(err)
		}
		binding := rawdb.HistoryStagingColdBinding{Version: 1, Bucket: 1, Epoch: 1, BindingEpoch: 1, ManifestEpoch: v6Manifest.Generation, Spans: spans}
		if err := mgr.CertifyColdRange(ctx, binding, func() error {
			return VerifyHistoryStagingColdBinding(ctx, dir, v6Manifest, binding, blocks)
		}); err != nil {
			t.Fatal(err)
		}
		// Build a valid V7+V13 replacement, then tamper its checksum so
		// precomputeHistoryV7StagingRebindCache MUST return a non-nil error.
		newH, newA, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f, ToTxNum: to, AggregationSteps: 1, Path: "history/new-v7-tampered.seg",
		}, changes, ranges)
		if err != nil {
			t.Fatal(err)
		}
		var oldH, oldI, oldA SegmentRef
		for _, r := range v6Refs {
			switch r.Kind {
			case SegmentHistory:
				oldH = r
			case SegmentInverted:
				oldI = r
			case SegmentAccessor:
				oldA = r
			}
		}
		badNewH := newH
		badNewH.Checksum = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
		if _, err := precomputeHistoryV7StagingRebindCache(ctx, dir, mgr, oldH, oldI, oldA, badNewH, newA); err == nil {
			t.Fatal("NEW-04: precomputeHistoryV7StagingRebindCache swallowed substantive authentication error")
		}
	})

	// 6. NEW-05: MigrateHistoryReferenceContext and MigrateHistoryCDCContext
	//    skip clustered V7+V13 pairs instead of aborting mixed inventories.
	t.Run("NEW05_ReferenceAndCDCMigrationsSkipV7", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()

		rows1, ranges1, f1, t1 := makeClusterableV7Changes(1, 10, 20, 6, 15)
		seg1, acc1, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f1, ToTxNum: t1, AggregationSteps: 1, Path: cfg.HistoryPath(f1, t1),
		}, rows1, ranges1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dir).Integrate(f1, t1, []SegmentRef{seg1, acc1}); err != nil {
			t.Fatal(err)
		}

		// Eligible V6 trio for reference migration.
		f2, t2, _ := seedClusterableV6History(t, db, 21, t1+1, 20, 6)
		refs2, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f2, t2, cfg.HistoryPath(f2, t2))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dir).Integrate(f2, t2, refs2); err != nil {
			t.Fatal(err)
		}
		refRes, err := MigrateHistoryReferenceContext(ctx, dir, HistoryReferenceMigrationOptions{DryRun: true, MaxTrios: 1})
		if err != nil {
			t.Fatalf("NEW-05: MigrateHistoryReferenceContext(dry-run) on mixed V7+V6 failed: %v", err)
		}
		if refRes.SkippedClusteredV7 != 1 || refRes.TotalTrios != 1 {
			t.Fatalf("NEW-05: unexpected reference migration dry-run result: %+v", refRes)
		}

		// Separate manifest with V7+V13 + R1 reference container for CDC migration.
		dirCDC := t.TempDir()
		segC1, accC1, err := writeHistoryKeyClusteredFiles(dirCDC, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f1, ToTxNum: t1, AggregationSteps: 1, Path: cfg.HistoryPath(f1, t1),
		}, rows1, ranges1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dirCDC).Integrate(f1, t1, []SegmentRef{segC1, accC1}); err != nil {
			t.Fatal(err)
		}
		rowsC2, _, fC2, tC2 := makeClusterableV7Changes(21, t1+1, 20, 6, 15)
		v6C2 := writeV6StateDomainHistorySegmentForTest(t, dirCDC, fC2, tC2, rowsC2)
		r1C2, err := CopyStateHistoryReferenceTrioRangeContext(ctx, dirCDC, v6C2, fC2, tC2, "history/state-domain-change-cdc-seed.seg", etl.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dirCDC).Integrate(fC2, tC2, r1C2); err != nil {
			t.Fatal(err)
		}
		cdcRes, err := MigrateHistoryCDCContext(ctx, dirCDC, HistoryCDCMigrationOptions{DryRun: true, MaxTrios: 1})
		if err != nil {
			t.Fatalf("NEW-05: MigrateHistoryCDCContext(dry-run) on mixed V7+R1 failed: %v", err)
		}
		if cdcRes.SkippedClusteredV7 != 1 || cdcRes.TotalTrios != 1 {
			t.Fatalf("NEW-05: unexpected CDC migration dry-run result: %+v", cdcRes)
		}
	})
}

func TestHistoryKeyClusteredV7_ThirdPassAuditRegressions(t *testing.T) {
	ctx := context.Background()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// 1. KC-02: Mixed compaction MUST accept legitimate split-block StateTxRange
	//    extending beyond the merged segment boundary (e.g., segment starts at
	//    tx 41 with block 7 spanning [40, 41]).
	t.Run("KC02_SplitBlockBoundaryAccepted", func(t *testing.T) {
		dir := t.TempDir()
		var b7, b8 common.Hash
		b7[0], b8[0] = 0x77, 0x88
		owner := makeV7TestAddress(7)
		splitChanges := []*rawdb.StateDomainChange{
			{BlockNum: 7, BlockHash: b7, TxNum: 41, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage, Key: bytes.Repeat([]byte{0x07}, 32), PrevExists: true, Prev: bytes.Repeat([]byte{0x11}, 32)},
			{BlockNum: 8, BlockHash: b8, TxNum: 42, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage, Key: bytes.Repeat([]byte{0x08}, 32), PrevExists: true, Prev: bytes.Repeat([]byte{0x22}, 32)},
		}
		splitRanges := []*rawdb.StateTxRange{
			{BlockNum: 7, BlockHash: b7, BeginTxNum: 40, EndTxNum: 41}, // extends below FromTxNum=41
			{BlockNum: 8, BlockHash: b8, BeginTxNum: 42, EndTxNum: 42},
		}
		v6Refs := writeLegalV6SegmentWithUnusedKeys(t, dir, 41, 42, splitChanges, splitRanges, nil)
		if _, err := NewAggregator(dir).Integrate(41, 42, v6Refs); err != nil {
			t.Fatal(err)
		}
		rows2, ranges2, f2, t2 := makeClusterableV7Changes(9, 43, 6, 4, 8)
		seg2, acc2, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f2, ToTxNum: t2, AggregationSteps: 1, Path: cfg.HistoryPath(f2, t2),
		}, rows2, ranges2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dir).Integrate(f2, t2, []SegmentRef{seg2, acc2}); err != nil {
			t.Fatal(err)
		}
		res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
			MaxSteps:       4,
			DeleteObsolete: true,
		})
		if err != nil || !res.Merged || res.SegmentsMerged != 2 {
			t.Fatalf("KC-02: mixed split-block compaction failed: merged=%v err=%v", res.Merged, err)
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
			t.Fatalf("KC-02: VerifyManifestFiles after split-block mixed compaction: %v", err)
		}
		m, _ := LoadProductionManifest(dir)
		var hRef SegmentRef
		for _, r := range m.Segments {
			if r.Kind == SegmentHistory {
				hRef = r
			}
		}
		got, gotRanges, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, hRef)
		if err != nil {
			t.Fatal(err)
		}
		if len(gotRanges) == 0 || gotRanges[0].BlockNum != 7 || gotRanges[0].BeginTxNum != 40 || gotRanges[0].EndTxNum != 41 {
			t.Fatalf("KC-02: split-block range not preserved: got=%+v", gotRanges)
		}
		want := append(append([]*rawdb.StateDomainChange(nil), splitChanges...), rows2...)
		assertStateDomainChangesSemanticEqual(t, got, want)
	})

	// 2. KC-09: Fallback selection looks ahead past an oversized R1 prefix to
	//    find a following V7 candidate, enforces ordinary idle streaming caps
	//    (4 GiB / 128M records / 64 sources), and preserves valid R1 prefixes
	//    when a trailing V7 exceeds streaming caps.
	t.Run("KC09_FallbackPeekAheadAndIdleStreamingCaps", func(t *testing.T) {
		mkCand := func(from, to, size uint64, name string) historyCompactionCandidate {
			return historyCompactionCandidate{
				history: SegmentRef{FromTxNum: from, ToTxNum: to, AggregationSteps: 1, Size: size, Path: name},
			}
		}
		oversizedR1 := historyReferenceCompactionInputBudget{
			HasReference: true, Records: 100_000, LogicalBytes: 10 << 20,
			ChunksUpper: historyReferenceMaxChunks + 100, SpansUpper: 100_000, RawUpper: 10 << 20,
		}
		smallR1 := historyReferenceCompactionInputBudget{
			HasReference: true, Records: 10_000, LogicalBytes: 1 << 20,
			ChunksUpper: 100, SpansUpper: 10_000, RawUpper: 1 << 20,
		}
		smallV7 := historyReferenceCompactionInputBudget{
			HasKeyClustered: true, Records: 300_000, LogicalBytes: 30 << 20,
		}
		hugeV7 := historyReferenceCompactionInputBudget{
			HasKeyClustered: true, Records: idleHistoryCompactionMaxInputRecords + 1, LogicalBytes: 6 << 30,
		}

		// Subcase A: [oversized-R1, oversized-R1, small-V7] with maxSteps=4
		// where original aligned pair [0:2] is R1-only and deferred. Fallback
		// at start=1 must look ahead past oversized r1b to find v7c and select
		// the aligned pair [r1b, v7c] as streaming.
		candsA := []historyCompactionCandidate{
			mkCand(1, 100, 10<<20, "r1a.seg"),
			mkCand(101, 200, 10<<20, "r1b.seg"),
			mkCand(201, 300, 10<<20, "v7c.seg"),
		}
		byPathA := map[string]historyReferenceCompactionInputBudget{
			"r1a.seg": oversizedR1,
			"r1b.seg": oversizedR1,
			"v7c.seg": smallV7,
		}
		selA, okA, errA := selectReferenceBudgetedHistoryCompactionRun(ctx, candsA, 2, 4, func(c historyCompactionCandidate) (historyReferenceCompactionInputBudget, error) {
			return byPathA[c.history.Path], nil
		})
		if errA != nil || !okA || selA.outputMode != historyCompactionOutputStreaming || len(selA.candidates) != 2 || selA.fromTxNum != 101 || selA.toTxNum != 300 {
			t.Fatalf("KC-09(A): expected [r1b, v7c] streaming selection past oversized R1 prefix, got ok=%v mode=%v len=%d [%d..%d] err=%v", okA, selA.outputMode, len(selA.candidates), selA.fromTxNum, selA.toTxNum, errA)
		}

		// Subcase B: [oversized-R1, huge-V7 (>128M records)] must defer with
		// streaming-fallback-budget.
		candsB := []historyCompactionCandidate{
			mkCand(1, 100, 10<<20, "r1.seg"),
			mkCand(101, 200, 10<<20, "huge-v7.seg"),
		}
		byPathB := map[string]historyReferenceCompactionInputBudget{
			"r1.seg":      oversizedR1,
			"huge-v7.seg": hugeV7,
		}
		selB, okB, errB := selectReferenceBudgetedHistoryCompactionRun(ctx, candsB, 2, 4, func(c historyCompactionCandidate) (historyReferenceCompactionInputBudget, error) {
			return byPathB[c.history.Path], nil
		})
		if errB != nil || okB || selB.referenceDeferReason != "streaming-fallback-budget" {
			t.Fatalf("KC-09(B): expected streaming-fallback-budget deferral for >128M records, got ok=%v reason=%q err=%v", okB, selB.referenceDeferReason, errB)
		}

		// Subcase C: [small-R1, small-R1, oversized-R1, huge-V7 (>4 GiB phys)]
		// (4 segments so original aligned run includes huge-V7 and is deferred)
		// must fall back to the valid [small-R1, small-R1] reference pair!
		candsC := []historyCompactionCandidate{
			mkCand(1, 100, 1<<20, "s1.seg"),
			mkCand(101, 200, 1<<20, "s2.seg"),
			mkCand(201, 300, 10<<20, "oversized-r1.seg"),
			mkCand(301, 400, idleHistoryCompactionMaxInputBytes+1, "huge-phys-v7.seg"),
		}
		byPathC := map[string]historyReferenceCompactionInputBudget{
			"s1.seg":           smallR1,
			"s2.seg":           smallR1,
			"oversized-r1.seg": oversizedR1,
			"huge-phys-v7.seg": smallV7,
		}
		selC, okC, errC := selectReferenceBudgetedHistoryCompactionRun(ctx, candsC, 2, 4, func(c historyCompactionCandidate) (historyReferenceCompactionInputBudget, error) {
			return byPathC[c.history.Path], nil
		})
		if errC != nil || !okC || selC.outputMode == historyCompactionOutputStreaming || len(selC.candidates) != 2 || selC.fromTxNum != 1 || selC.toTxNum != 200 {
			t.Fatalf("KC-09(C): expected [small-R1, small-R1] reference fallback when trailing V7 exceeds 4 GiB, got ok=%v mode=%v len=%d [%d..%d] err=%v", okC, selC.outputMode, len(selC.candidates), selC.fromTxNum, selC.toTxNum, errC)
		}
	})

	// 3. NEW-02: Offline V7 chronological range iteration propagates ETL
	//    TempDir on a read-only snapshot dir and verification scratch accounts
	//    for chronological spill even below the 262K ordinal cap.
	t.Run("NEW02_ReadOnlyChronoIterationAndScratchBudget", func(t *testing.T) {
		snapDir := t.TempDir()
		// > historyKeyClusteredInlineMaxRecords (4096) so IterateChronological MUST spill!
		changes, ranges, f, to := makeClusterableV7Changes(1, 100, 600, 8, 40)
		if len(changes) <= historyKeyClusteredInlineMaxRecords {
			t.Fatalf("fixture too small to force spill: %d <= %d", len(changes), historyKeyClusteredInlineMaxRecords)
		}
		segRef, accRef, err := writeHistoryKeyClusteredFiles(snapDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f, ToTxNum: to, AggregationSteps: 1, Path: cfg.HistoryPath(f, to),
		}, changes, ranges)
		if err != nil {
			t.Fatal(err)
		}
		m, err := NewAggregator(snapDir).Integrate(f, to, []SegmentRef{segRef, accRef})
		if err != nil {
			t.Fatal(err)
		}
		needed, err := InspectStateDomainHistoryVerificationContext(ctx, snapDir, m.Segments)
		minWant := uint64(1<<20) + uint64(len(changes))*160
		if err != nil || needed < minWant {
			t.Fatalf("NEW-02: InspectStateDomainHistoryVerificationContext = %d (err=%v), want >= %d", needed, err, minWant)
		}

		// Lock snapshot dir read-only; IterateStateDomainHistoryRangeWithOptionsContext
		// must spill to writableTmp instead of touching snapDir.
		histSub := filepath.Join(snapDir, "history")
		_ = os.Chmod(histSub, 0o555)
		_ = os.Chmod(snapDir, 0o555)
		t.Cleanup(func() {
			_ = os.Chmod(snapDir, 0o755)
			_ = os.Chmod(histSub, 0o755)
		})
		var hRef SegmentRef
		for _, r := range m.Segments {
			if r.Kind == SegmentHistory {
				hRef = r
			}
		}
		writableTmp := t.TempDir()
		var count int
		err = IterateStateDomainHistoryRangeWithOptionsContext(ctx, snapDir, m, hRef, f, to, RestoreETLOptions{
			TempDir:     writableTmp,
			BufferLimit: 64 << 10,
		}, func(*rawdb.StateDomainChange) (bool, error) {
			count++
			return true, nil
		})
		if err != nil {
			t.Fatalf("NEW-02: IterateStateDomainHistoryRangeWithOptionsContext on read-only dir failed: %v", err)
		}
		if count != len(changes) {
			t.Fatalf("NEW-02: iterated %d rows, want %d", count, len(changes))
		}
	})

	// 4. NEW-04: ErrHistoryStagingConflict is NOT classified as transient.
	t.Run("NEW04_StagingConflictIsNotTransient", func(t *testing.T) {
		if isTransientStagingPrecomputeError(rawdb.ErrHistoryStagingConflict) {
			t.Fatal("NEW-04: ErrHistoryStagingConflict must NOT be classified as transient")
		}
		if !isTransientStagingPrecomputeError(rawdb.ErrHistoryStagingResetting) || !isTransientStagingPrecomputeError(os.ErrNotExist) {
			t.Fatal("NEW-04: ErrHistoryStagingResetting and os.ErrNotExist should remain transient")
		}
	})

	// 5. KC-13: Aggregate span memory ceiling and single-pass multi-retired-ID scan.
	t.Run("KC13_AggregateSpanCapAndMultiRetiredIDSingleScan", func(t *testing.T) {
		// Part A: Aggregate span ceiling invariant across inserts and merges.
		capCache := newHistoryStagingV7PrecomputedCache(t.TempDir())
		makeSpans := func(offset, n int) map[historyStagingV7SpanKey]rawdb.HistoryStagingColdSpan {
			m := make(map[historyStagingV7SpanKey]rawdb.HistoryStagingColdSpan, n)
			for i := 0; i < n; i++ {
				m[historyStagingV7SpanKey{from: uint64(offset + i), to: uint64(offset + i)}] = rawdb.HistoryStagingColdSpan{}
			}
			return m
		}
		for i := 0; i < 6; i++ {
			var id [32]byte
			binary.BigEndian.PutUint64(id[:8], uint64(i+1))
			capCache.put(&historyStagingV7PrecomputedTrio{id: id, spans: makeSpans(i*20000, 20000)})
			if capCache.totalSpans > historyStagingV7PrecomputedMaxTotalSpans {
				t.Fatalf("KC-13: totalSpans=%d exceeded cap=%d after insert %d", capCache.totalSpans, historyStagingV7PrecomputedMaxTotalSpans, i)
			}
		}
		// Merge into an existing trio that would push totalSpans over the cap.
		var id5 [32]byte
		binary.BigEndian.PutUint64(id5[:8], 6)
		capCache.put(&historyStagingV7PrecomputedTrio{id: id5, spans: makeSpans(500000, 50000)})
		if capCache.totalSpans > historyStagingV7PrecomputedMaxTotalSpans {
			t.Fatalf("KC-13: totalSpans=%d exceeded cap=%d after same-trio merge", capCache.totalSpans, historyStagingV7PrecomputedMaxTotalSpans)
		}

		// Part B: 2 distinct retired V6 trios (bucket 1 and bucket 2) replaced
		// by 1 merged V7+V13 segment -> reconcileHistoryStagingColdDependencies
		// MUST scan V7 exactly ONCE across both retired IDs!
		dir := t.TempDir()
		const bucketBlks = int(rawdb.StateHistoryChunkBucketBlocks)
		rows1, ranges1, f1, t1 := makeClusterableV7Changes(rawdb.StateHistoryChunkBucketBlocks, 10000, bucketBlks, 2, 20)
		rows2, ranges2, f2, t2 := makeClusterableV7Changes(2*rawdb.StateHistoryChunkBucketBlocks, t1+1, bucketBlks, 2, 20)
		v6Refs1 := writeV6StateDomainHistorySegmentForTest(t, dir, f1, t1, rows1)
		v6Refs2 := writeV6StateDomainHistorySegmentForTest(t, dir, f2, t2, rows2)
		if _, err := NewAggregator(dir).Integrate(f1, t1, v6Refs1); err != nil {
			t.Fatal(err)
		}
		v6Manifest, err := NewAggregator(dir).Integrate(f2, t2, v6Refs2)
		if err != nil {
			t.Fatal(err)
		}

		root := t.TempDir()
		hot, _ := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
		defer hot.Close()
		stage, _ := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
		defer stage.Close()
		mgr, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: 1, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{11}, TargetID: [32]byte{12},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := mgr.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := mgr.InitializeOfflineSourceRoutes(ctx, 1, 1, 2); err != nil {
			t.Fatal(err)
		}
		allRanges := append(append([]*rawdb.StateTxRange(nil), ranges1...), ranges2...)
		for _, r := range allRanges {
			if err := rawdb.WriteStateTxRange(hot, r.BlockNum, r.BlockHash, r.BeginTxNum, r.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		mask := make([]bool, bucketBlks)
		for i := range mask {
			mask[i] = true
		}
		bucketProofs := make([][]rawdb.HistoryStagingBlockProof, 2)
		for b, rs := range [][]*rawdb.StateTxRange{ranges1, ranges2} {
			blocks := make([]rawdb.HistoryStagingBlockProof, bucketBlks)
			for i, r := range rs {
				blocks[i] = rawdb.HistoryStagingBlockProof{Number: r.BlockNum, Hash: r.BlockHash, BeginTxNum: r.BeginTxNum, EndTxNum: r.EndTxNum}
			}
			bucketProofs[b] = blocks
			spans, err := BuildHistoryStagingColdSpans(ctx, dir, v6Manifest, blocks, mask)
			if err != nil {
				t.Fatalf("certify bucket %d: %v", b+1, err)
			}
			binding := rawdb.HistoryStagingColdBinding{
				Version: 1, Bucket: uint64(b + 1), Epoch: 1, BindingEpoch: 1, ManifestEpoch: v6Manifest.Generation, Spans: spans,
			}
			if err := mgr.CertifyColdRange(ctx, binding, func() error {
				return VerifyHistoryStagingColdBinding(ctx, dir, v6Manifest, binding, blocks)
			}); err != nil {
				t.Fatalf("CertifyColdRange bucket %d: %v", b+1, err)
			}
		}

		// Build 1 merged V7+V13 replacing BOTH V6 trios.
		allRows := append(append([]*rawdb.StateDomainChange(nil), rows1...), rows2...)
		mergedH, mergedA, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f1, ToTxNum: t2, AggregationSteps: 2, Path: cfg.HistoryPath(f1, t2),
		}, allRows, allRanges)
		if err != nil {
			t.Fatal(err)
		}
		mergedManifest := NewManifest(f1, t2, []SegmentRef{mergedH, mergedA})
		mergedManifest.Retired = append(append([]SegmentRef(nil), v6Refs1...), v6Refs2...)
		mergedManifest.Generation = v6Manifest.Generation + 1
		if err := PublishManifest(dir, mergedManifest); err != nil {
			t.Fatal(err)
		}

		v7Cache := newHistoryStagingV7PrecomputedCache(dir)
		if err := reconcileHistoryStagingColdDependencies(withHistoryStagingV7PrecomputedCache(ctx, v7Cache), dir, mergedManifest, mgr); err != nil {
			t.Fatalf("KC-13: multi-retired-ID reconcile failed: %v", err)
		}
		if v7Cache.scans != 1 {
			t.Fatalf("KC-13: expected exactly 1 V7 scan across 2 distinct retired IDs, got %d", v7Cache.scans)
		}
		for b := 0; b < 2; b++ {
			rb, present, err := mgr.ReadColdBindingAt(1, uint64(b+1))
			if err != nil || !present || rb.BindingEpoch != 2 {
				t.Fatalf("KC-13: bucket %d rebound binding invalid: present=%v epoch=%d err=%v", b+1, present, rb.BindingEpoch, err)
			}
			if err := VerifyHistoryStagingColdBinding(ctx, dir, mergedManifest, rb, bucketProofs[b]); err != nil {
				t.Fatalf("KC-13: uncached VerifyHistoryStagingColdBinding bucket %d failed: %v", b+1, err)
			}
		}
	})

	// 6. Pass-4 regressions:
	//    - NEW-02: exact 2x multi-pass scratch bound for large variable-length keys
	//    - KC-09: zero manifest Size cannot bypass physical byte admission
	//    - KC-13: bounded batching across > maxBatchSpans / > maxBatchTxRanges completes
	//      with zero discarded work and exact bounded scans.
	t.Run("Pass4_LargeKeyScratch_ZeroManifestSize_BoundedBatching", func(t *testing.T) {
		// (a) NEW-02: V7 segment with 4 KiB keys must budget >= 2*(36*count + totalKeyBytes + rawPayload).
		dirBigKey := t.TempDir()
		var bh common.Hash
		bh[0] = 0x99
		longKey := bytes.Repeat([]byte{0x42}, 4096)
		owner := makeV7TestAddress(9)
		var bigKeyChanges []*rawdb.StateDomainChange
		var bigKeyRanges []*rawdb.StateTxRange
		for i := uint64(0); i < 10; i++ {
			tx := 100 + i
			bigKeyChanges = append(bigKeyChanges, &rawdb.StateDomainChange{
				BlockNum: 1 + i, BlockHash: bh, TxNum: tx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
				Domain: kvdomains.ContractStorage, Key: longKey, PrevExists: true, Prev: []byte{byte(i)},
			})
			bigKeyRanges = append(bigKeyRanges, &rawdb.StateTxRange{BlockNum: 1 + i, BlockHash: bh, BeginTxNum: tx, EndTxNum: tx})
		}
		segBK, accBK, err := writeHistoryKeyClusteredFiles(dirBigKey, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 100, ToTxNum: 109, AggregationSteps: 1, Path: cfg.HistoryPath(100, 109),
		}, bigKeyChanges, bigKeyRanges)
		if err != nil {
			t.Fatal(err)
		}
		mBK, err := NewAggregator(dirBigKey).Integrate(100, 109, []SegmentRef{segBK, accBK})
		if err != nil {
			t.Fatal(err)
		}
		neededBK, err := InspectStateDomainHistoryVerificationContext(ctx, dirBigKey, mBK.Segments)
		// Each encoded key is > 4096 bytes => 10 records => totalKeyBytes > 40960 => 2x > 81920 bytes above 1 MiB!
		wantMinBK := uint64(1<<20) + 2*(10*36+10*4096)
		if err != nil || neededBK < wantMinBK {
			t.Fatalf("NEW-02(Pass4): large-key V7 scratch=%d (err=%v), want >= %d", neededBK, err, wantMinBK)
		}
		if _, err := VerifyManifestFiles(dirBigKey, VerifyManifestOptions{}); err != nil {
			t.Fatalf("NEW-02(Pass4): VerifyManifestFiles on large-key V7 failed: %v", err)
		}

		// (b) KC-09: On-disk PhysicalBytes measured by readHistoryReferenceCompactionInputBudget
		//     is populated even when manifest ref.Size == 0, and blocks > 4 GiB runs!
		candZeroSize := historyCompactionCandidate{
			history:    SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 100, ToTxNum: 109, Size: 0, Path: segBK.Path},
			companions: []SegmentRef{{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 100, ToTxNum: 109, Size: 0, SelfIndexed: true, Path: accBK.Path}},
		}
		inBudget, err := readHistoryReferenceCompactionInputBudget(ctx, dirBigKey, candZeroSize)
		if err != nil || !inBudget.HasKeyClustered || inBudget.PhysicalBytes < segBK.Size+accBK.Size {
			t.Fatalf("KC-09(Pass4): readHistoryReferenceCompactionInputBudget with Size=0 got phys=%d want>=%d err=%v", inBudget.PhysicalBytes, segBK.Size+accBK.Size, err)
		}
		overCapBudget := inBudget
		overCapBudget.PhysicalBytes = idleHistoryCompactionMaxInputBytes + 1
		if historyKeyClusteredStreamingRunWithinBudget([]historyCompactionCandidate{candZeroSize}, []historyReferenceCompactionInputBudget{overCapBudget}) {
			t.Fatal("KC-09(Pass4): >4 GiB PhysicalBytes with manifest Size=0 wrongly passed streaming budget")
		}

		// (c) KC-13: Bounded batching when maxBatchSpans=1 or maxBatchTxRanges=1024
		//     across 2 buckets completes in 2 exact batches with zero discarded work!
		prevMaxSpans := testHistoryStagingV7PrecomputeMaxBatchSpans
		prevMaxTx := testHistoryStagingV7PrecomputeMaxBatchTxRanges
		testHistoryStagingV7PrecomputeMaxBatchSpans = 1
		testHistoryStagingV7PrecomputeMaxBatchTxRanges = rawdb.StateHistoryChunkBucketBlocks
		defer func() {
			testHistoryStagingV7PrecomputeMaxBatchSpans = prevMaxSpans
			testHistoryStagingV7PrecomputeMaxBatchTxRanges = prevMaxTx
		}()
		dirB := t.TempDir()
		const bBlks = int(rawdb.StateHistoryChunkBucketBlocks)
		r1, tr1, f1, t1 := makeClusterableV7Changes(rawdb.StateHistoryChunkBucketBlocks, 30000, bBlks, 2, 16)
		r2, tr2, f2, t2 := makeClusterableV7Changes(2*rawdb.StateHistoryChunkBucketBlocks, t1+1, bBlks, 2, 16)
		v6a := writeV6StateDomainHistorySegmentForTest(t, dirB, f1, t1, r1)
		v6b := writeV6StateDomainHistorySegmentForTest(t, dirB, f2, t2, r2)
		if _, err := NewAggregator(dirB).Integrate(f1, t1, v6a); err != nil {
			t.Fatal(err)
		}
		v6m, err := NewAggregator(dirB).Integrate(f2, t2, v6b)
		if err != nil {
			t.Fatal(err)
		}
		rootB := t.TempDir()
		hotB, _ := rawdb.NewPebbleDB(filepath.Join(rootB, "hot"), 16, 16)
		defer hotB.Close()
		stageB, _ := rawdb.NewHistoryStagingPebbleDB(filepath.Join(rootB, "stage"), 16, 16, false)
		defer stageB.Close()
		mgrB, err := rawdb.NewHistoryStagingManager(hotB, stageB, rawdb.HistoryStagingIdentity{
			Version: 1, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{15}, TargetID: [32]byte{16},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := mgrB.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := mgrB.InitializeOfflineSourceRoutes(ctx, 1, 1, 2); err != nil {
			t.Fatal(err)
		}
		allTR := append(append([]*rawdb.StateTxRange(nil), tr1...), tr2...)
		for _, r := range allTR {
			if err := rawdb.WriteStateTxRange(hotB, r.BlockNum, r.BlockHash, r.BeginTxNum, r.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		maskB := make([]bool, bBlks)
		for i := range maskB {
			maskB[i] = true
		}
		bProofs := make([][]rawdb.HistoryStagingBlockProof, 2)
		for b, rs := range [][]*rawdb.StateTxRange{tr1, tr2} {
			blocks := make([]rawdb.HistoryStagingBlockProof, bBlks)
			for i, r := range rs {
				blocks[i] = rawdb.HistoryStagingBlockProof{Number: r.BlockNum, Hash: r.BlockHash, BeginTxNum: r.BeginTxNum, EndTxNum: r.EndTxNum}
			}
			bProofs[b] = blocks
			spans, err := BuildHistoryStagingColdSpans(ctx, dirB, v6m, blocks, maskB)
			if err != nil {
				t.Fatal(err)
			}
			binding := rawdb.HistoryStagingColdBinding{Version: 1, Bucket: uint64(b + 1), Epoch: 1, BindingEpoch: 1, ManifestEpoch: v6m.Generation, Spans: spans}
			if err := mgrB.CertifyColdRange(ctx, binding, func() error { return VerifyHistoryStagingColdBinding(ctx, dirB, v6m, binding, blocks) }); err != nil {
				t.Fatal(err)
			}
		}
		allR := append(append([]*rawdb.StateDomainChange(nil), r1...), r2...)
		mH, mA, err := writeHistoryKeyClusteredFiles(dirB, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: f1, ToTxNum: t2, AggregationSteps: 2, Path: cfg.HistoryPath(f1, t2),
		}, allR, allTR)
		if err != nil {
			t.Fatal(err)
		}
		mm := NewManifest(f1, t2, []SegmentRef{mH, mA})
		mm.Retired = append(append([]SegmentRef(nil), v6a...), v6b...)
		mm.Generation = v6m.Generation + 1
		if err := PublishManifest(dirB, mm); err != nil {
			t.Fatal(err)
		}
		v7c := newHistoryStagingV7PrecomputedCache(dirB)
		if err := reconcileHistoryStagingColdDependencies(withHistoryStagingV7PrecomputedCache(ctx, v7c), dirB, mm, mgrB); err != nil {
			t.Fatalf("KC-13(Pass4): bounded-batch reconcile failed: %v", err)
		}
		if v7c.scans != 2 {
			t.Fatalf("KC-13(Pass4): expected exactly 2 bounded-batch scans (1 span/batch across 2 buckets), got %d", v7c.scans)
		}
		for b := 0; b < 2; b++ {
			rb, present, err := mgrB.ReadColdBindingAt(1, uint64(b+1))
			if err != nil || !present || rb.BindingEpoch != 2 {
				t.Fatalf("KC-13(Pass4): bucket %d rebound binding invalid: present=%v epoch=%d err=%v", b+1, present, rb.BindingEpoch, err)
			}
			if err := VerifyHistoryStagingColdBinding(ctx, dirB, mm, rb, bProofs[b]); err != nil {
				t.Fatalf("KC-13(Pass4): uncached verify bucket %d failed: %v", b+1, err)
			}
		}

		// (d) Pass-5: O(log N + K) retired-range index + complete pre-publication
		//     validation of buckets beyond Batch 1's cap.
		entries := make([]historyStagingRetiredRange, 1000)
		for i := range entries {
			var cid [32]byte
			binary.BigEndian.PutUint64(cid[:8], uint64(i+1))
			entries[i] = historyStagingRetiredRange{
				contentID:   cid,
				fromTx:      uint64(i*100 + 1),
				toTx:        uint64((i + 1) * 100),
				prefixMaxTo: uint64((i + 1) * 100),
			}
		}
		rIdx := &historyStagingRetiredIndex{entries: entries}
		gotOverlap := rIdx.overlapping(50001, 50300) // matches entries 500, 501, 502
		if len(gotOverlap) != 3 || binary.BigEndian.Uint64(gotOverlap[0][:8]) != 501 || binary.BigEndian.Uint64(gotOverlap[2][:8]) != 503 {
			t.Fatalf("Pass5: retiredIndex.overlapping got %d entries (first=%d), want 3 (501..503)", len(gotOverlap), binary.BigEndian.Uint64(gotOverlap[0][:8]))
		}

		// Verify precomputeHistoryV7StagingRebindCache validates bucket 2 EVEN
		// WHEN maxBatchSpans=1 stops Batch 1 after bucket 1: deleting a canonical
		// StateTxRange row in bucket 2 must fail closed BEFORE publication!
		dirPre := t.TempDir()
		rAll, trAll, fAll, tAll := makeClusterableV7Changes(rawdb.StateHistoryChunkBucketBlocks, 40000, 2*bBlks, 2, 16)
		v6Pre := writeV6StateDomainHistorySegmentForTest(t, dirPre, fAll, tAll, rAll)
		v6PreM, err := NewAggregator(dirPre).Integrate(fAll, tAll, v6Pre)
		if err != nil {
			t.Fatal(err)
		}
		rootPre := t.TempDir()
		hotPre, _ := rawdb.NewPebbleDB(filepath.Join(rootPre, "hot"), 16, 16)
		defer hotPre.Close()
		stagePre, _ := rawdb.NewHistoryStagingPebbleDB(filepath.Join(rootPre, "stage"), 16, 16, false)
		defer stagePre.Close()
		mgrPre, err := rawdb.NewHistoryStagingManager(hotPre, stagePre, rawdb.HistoryStagingIdentity{
			Version: 1, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{19}, TargetID: [32]byte{20},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := mgrPre.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := mgrPre.InitializeOfflineSourceRoutes(ctx, 1, 1, 2); err != nil {
			t.Fatal(err)
		}
		for _, r := range trAll {
			if err := rawdb.WriteStateTxRange(hotPre, r.BlockNum, r.BlockHash, r.BeginTxNum, r.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		for b := 0; b < 2; b++ {
			blocks := make([]rawdb.HistoryStagingBlockProof, bBlks)
			for i, r := range trAll[b*bBlks : (b+1)*bBlks] {
				blocks[i] = rawdb.HistoryStagingBlockProof{Number: r.BlockNum, Hash: r.BlockHash, BeginTxNum: r.BeginTxNum, EndTxNum: r.EndTxNum}
			}
			spans, err := BuildHistoryStagingColdSpans(ctx, dirPre, v6PreM, blocks, maskB)
			if err != nil {
				t.Fatal(err)
			}
			binding := rawdb.HistoryStagingColdBinding{Version: 1, Bucket: uint64(b + 1), Epoch: 1, BindingEpoch: 1, ManifestEpoch: v6PreM.Generation, Spans: spans}
			if err := mgrPre.CertifyColdRange(ctx, binding, func() error { return VerifyHistoryStagingColdBinding(ctx, dirPre, v6PreM, binding, blocks) }); err != nil {
				t.Fatal(err)
			}
		}
		// Now delete a canonical StateTxRange row inside bucket 2 (beyond Batch 1's cap=1).
		if err := rawdb.DeleteStateTxRange(hotPre, trAll[bBlks+10].BlockNum); err != nil {
			t.Fatal(err)
		}
		newHPre, newAPre, err := writeHistoryKeyClusteredFiles(dirPre, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: fAll, ToTxNum: tAll, AggregationSteps: 1, Path: "history/pre-v7.seg",
		}, rAll, trAll)
		if err != nil {
			t.Fatal(err)
		}
		var oH, oI, oA SegmentRef
		for _, r := range v6Pre {
			switch r.Kind {
			case SegmentHistory:
				oH = r
			case SegmentInverted:
				oI = r
			case SegmentAccessor:
				oA = r
			}
		}
		if _, err := precomputeHistoryV7StagingRebindCache(ctx, dirPre, mgrPre, oH, oI, oA, newHPre, newAPre); err == nil {
			t.Fatal("Pass5: precomputeHistoryV7StagingRebindCache missed missing canonical proof row in bucket 2 beyond Batch 1 cap")
		}
	})
}
