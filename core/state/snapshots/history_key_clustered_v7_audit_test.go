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
	"testing"
	"unsafe"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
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

	changes, ranges, fromTx, toTx := makeClusterableV7Changes(1, 10, 60, 10, 540)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatal(err)
	}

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

func TestHistoryKeyClusteredV7_AuditKC11AndKC12_BatchCursorAndCacheCharge(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	changes, ranges, fromTx, toTx := makeClusterableV7Changes(1, 10, 120, 12, 1200)
	segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: fromTx, ToTxNum: toTx, AggregationSteps: 1,
		Path: cfg.HistoryPath(fromTx, toTx),
	}, changes, ranges)
	if err != nil {
		t.Fatal(err)
	}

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

	kc := unwrapHistoryKeyClusteredSegmentReader(segReader)
	if kc == nil {
		t.Fatal("KC-12: unwrapHistoryKeyClusteredSegmentReader returned nil")
	}
	wantShared := cap(kc.pages)*int(unsafe.Sizeof(historyKeyClusteredPageDirEntry{})) + (64 << 10)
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

func TestHistoryKeyClusteredV7_AuditKC15_RestoreFromReadOnlySnapshotDir(t *testing.T) {
	snapDir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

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
}

func TestHistoryKeyClusteredV7_SecondPassAuditRegressions(t *testing.T) {
	ctx := context.Background()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	t.Run("KC12_PrivateLRUByteCeiling", func(t *testing.T) {
		dir := t.TempDir()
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
}

func TestHistoryKeyClusteredV7_ThirdPassAuditRegressions(t *testing.T) {
	ctx := context.Background()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	t.Run("NEW02_ReadOnlyChronoIterationAndScratchBudget", func(t *testing.T) {
		snapDir := t.TempDir()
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

	t.Run("Pass4_LargeKeyScratchAndBoundedBatching", func(t *testing.T) {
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
		wantMinBK := uint64(1<<20) + 2*(10*36+10*4096)
		if err != nil || neededBK < wantMinBK {
			t.Fatalf("NEW-02(Pass4): large-key V7 scratch=%d (err=%v), want >= %d", neededBK, err, wantMinBK)
		}
		if _, err := VerifyManifestFiles(dirBigKey, VerifyManifestOptions{}); err != nil {
			t.Fatalf("NEW-02(Pass4): VerifyManifestFiles on large-key V7 failed: %v", err)
		}
	})
}
