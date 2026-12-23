package rawdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestStateChangePostingV4ETLSplitsFramesAtEpochBoundary(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	owner := common.Address{0x41, 0xbb}
	slot := []byte("cross-epoch-slot")
	blocks := []uint64{65530, 65535, 65536, 65540, 131072}

	collector, err := newStateChangePostingCollector(blocks[0], blocks[len(blocks)-1], etl.Options{TempDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer collector.Close()

	for i, b := range blocks {
		if err := collector.Collect(&StateDomainChange{
			BlockNum:   b,
			TxNum:      uint64(i + 1),
			Seq:        1,
			FlatDomain: StateFlatDomainKVLatest,
			Owner:      owner,
			Domain:     kvdomains.ContractStorage,
			Key:        slot,
		}); err != nil {
			t.Fatal(err)
		}
	}
	res, err := collector.Load(db, nil)
	if err != nil {
		t.Fatal(err)
	}
	// 5 blocks across 3 epochs (0, 1, 2) MUST produce 3 single-epoch v4 frames,
	// never 1 combined cross-epoch frame.
	if res.PostingRows != 3 {
		t.Fatalf("ETL PostingRows = %d, want 3 single-epoch frames", res.PostingRows)
	}

	latestKey := StateKVLatestCommitmentKey(owner, 0, kvdomains.ContractStorage, slot)
	hash := stateChangePostingHash(latestKey)
	for _, first := range []uint64{65530, 65536, 131072} {
		val, err := db.Get(stateChangePostingV4Key(hash, first))
		if err != nil {
			t.Fatalf("missing expected v4 frame at firstBlock=%d: %v", first, err)
		}
		decoded, err := decodeStateChangePosting(first, val)
		if err != nil {
			t.Fatalf("decode v4 frame %d: %v", first, err)
		}
		wantEpoch := StateChangePostingEpoch(first)
		for _, b := range decoded {
			if StateChangePostingEpoch(b) != wantEpoch {
				t.Fatalf("v4 frame at %d crossed epoch: block %d in epoch %d, want %d", first, b, StateChangePostingEpoch(b), wantEpoch)
			}
		}
	}

	var got []uint64
	if err := iterateStateChangePostingCandidatesContext(context.Background(), db, latestKey, 0, ^uint64(0), func(b uint64) (bool, error) {
		got = append(got, b)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, blocks) {
		t.Fatalf("ETL v4 candidates = %v, want %v", got, blocks)
	}
}

func TestStateChangePostingV4EpochRangeDropAndDirectoryProtection(t *testing.T) {
	dir := t.TempDir()
	hot, err := NewPebbleDB(filepath.Join(dir, "hot"), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	history, err := NewPebbleDB(filepath.Join(dir, "history"), 16, 16)
	if err != nil {
		hot.Close()
		t.Fatal(err)
	}
	db := NewDirectHistoryStore(hot, history)
	t.Cleanup(func() { _ = db.Close() })

	makeKey := func(name string) ([]byte, [32]byte) {
		lk := StateKVLatestCommitmentKey(common.Address{0x41, 0xcc}, 0, kvdomains.ContractStorage, []byte(name))
		return lk, stateChangePostingHash(lk)
	}
	putDir := func(lk []byte) {
		if err := db.Put(stateChangeKeyDirectoryKey(lk), nil); err != nil {
			t.Fatal(err)
		}
	}
	putV4 := func(lk []byte, blocks ...uint64) []byte {
		putDir(lk)
		h := stateChangePostingHash(lk)
		enc, err := encodeStateChangePosting(blocks)
		if err != nil {
			t.Fatal(err)
		}
		k := stateChangePostingV4Key(h, blocks[0])
		if err := db.Put(k, enc); err != nil {
			t.Fatal(err)
		}
		return k
	}

	// C: v4 only in expired epochs 0 and 1 -> dropped via O(1) DeleteRange, directory deleted
	keyC, _ := makeKey("C-v4-expired-epochs")
	postC0 := putV4(keyC, 100, 500)
	postC1 := putV4(keyC, 70000)
	// D: v4 in expired epoch 1, expired frame in straddling epoch 2 (131072 <= 140000),
	// AND live frame in straddling epoch 2 (150000 > 140000) -> epoch 1 dropped by range delete,
	// 131072 deleted by row prune, 150000 retained, directory retained
	keyD, _ := makeKey("D-v4-straddle")
	postD1 := putV4(keyD, 70000)
	postD2Expired := putV4(keyD, 131072)
	postD2Live := putV4(keyD, 150000)
	// E: v4 ONLY in active epoch 3 (200000 > 140000) -> retained without frame decode,
	// hash seeded into LiveFilter so directory is NEVER falsely deleted!
	keyE, _ := makeKey("E-v4-active-only")
	postE3 := putV4(keyE, 200000)

	// Confirm v4 keys routed exclusively to history Pebble, never hot Pebble.
	if has, err := hot.Has(postE3); err != nil || has {
		t.Fatalf("v4 posting leaked into hot Pebble: has=%v err=%v", has, err)
	}
	if has, err := history.Has(postE3); err != nil || !has {
		t.Fatalf("v4 posting missing from history Pebble: has=%v err=%v", has, err)
	}

	// Run chunked posting prune with LiveFilter through prunedThrough = 140000 (expiredEndEpoch = 2).
	filter := NewStateChangeLivePostingFilter(64 << 10)
	limits := StateChangePostingPruneLimits{
		MaxScannedRows:  2,
		MaxScannedBytes: 1 << 20,
		MaxDeleteBytes:  1 << 20,
		MaxDuration:     time.Second,
		LiveFilter:      filter,
	}
	var (
		cursor       []byte
		rangeDeletes uint64
		epochsDrop   uint64
		rowsDeleted  uint64
	)
	for i := 0; i < 16; i++ {
		res, err := PruneStaleStateChangePostingChunkContext(context.Background(), db, 140000, cursor, limits)
		if err != nil {
			t.Fatalf("chunk %d: %v", i, err)
		}
		cursor = res.NextCursor
		rangeDeletes += res.V4RangeDeletes
		epochsDrop += res.V4EpochsDropped
		rowsDeleted += res.RowsDeleted
		if res.Complete {
			break
		}
		if i == 15 {
			t.Fatal("posting sweep did not complete")
		}
	}
	if rangeDeletes != 1 || epochsDrop != 2 {
		t.Fatalf("v4 rangeDeletes=%d epochsDropped=%d, want 1/2 (epochs 0 and 1)", rangeDeletes, epochsDrop)
	}
	// Rows deleted individually: postD2Expired (v4 straddling epoch 2) = 1.
	if rowsDeleted != 1 {
		t.Fatalf("individual rowsDeleted=%d, want 1 (postD2Expired)", rowsDeleted)
	}

	assertExists := func(k []byte, want bool, label string) {
		t.Helper()
		got, err := db.Has(k)
		if err != nil || got != want {
			t.Fatalf("%s exists=%v err=%v, want %v", label, got, err, want)
		}
	}
	assertExists(postC0, false, "postC0 (v4 epoch 0 dropped)")
	assertExists(postC1, false, "postC1 (v4 epoch 1 dropped)")
	assertExists(postD1, false, "postD1 (v4 epoch 1 dropped)")
	assertExists(postD2Expired, false, "postD2Expired (v4 epoch 2 <= 140000)")
	assertExists(postD2Live, true, "postD2Live (v4 epoch 2 > 140000)")
	assertExists(postE3, true, "postE3 (v4 active epoch 3)")

	// Verify LiveFilter contains D, E and rejects C.
	for _, tc := range []struct {
		name string
		lk   []byte
		want bool
	}{
		{"C", keyC, false},
		{"D", keyD, true},
		{"E", keyE, true},
	} {
		if got := filter.MayContainHash(stateChangePostingHash(tc.lk)); got != tc.want {
			t.Fatalf("LiveFilter(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}

	// Run directory GC using LiveFilter, and also verify fallback direct SeekPrefix
	// without LiveFilter preserves V4-only key E while deleting orphans.
	view := stagingGCPinnedView(t, db)
	dirRes, err := PruneStagingStateChangeDirectoryChunk(context.Background(), db, view, nil, StateChangePostingPruneLimits{
		MaxScannedRows:  100,
		MaxScannedBytes: 1 << 20,
		MaxDeleteBytes:  1 << 20,
		MaxDuration:     time.Second,
		LiveFilter:      filter,
	})
	if err != nil || !dirRes.Complete || dirRes.RowsDeleted != 1 {
		t.Fatalf("directory GC with LiveFilter = %+v err=%v, want complete with 1 deleted (C)", dirRes, err)
	}
	assertExists(stateChangeKeyDirectoryKey(keyC), false, "dir C")
	assertExists(stateChangeKeyDirectoryKey(keyD), true, "dir D")
	assertExists(stateChangeKeyDirectoryKey(keyE), true, "dir E")

	// Re-seed orphan directory row for C and run directory GC WITHOUT LiveFilter
	// (testing the PrefixSeeker v4 epoch-jumping fallback).
	putDir(keyC)
	view2 := stagingGCPinnedView(t, db)
	dirRes2, err := PruneStagingStateChangeDirectoryChunk(context.Background(), db, view2, nil, StateChangePostingPruneLimits{
		MaxScannedRows:  100,
		MaxScannedBytes: 1 << 20,
		MaxDeleteBytes:  1 << 20,
		MaxDuration:     time.Second,
	})
	if err != nil || !dirRes2.Complete || dirRes2.RowsDeleted != 1 {
		t.Fatalf("directory GC without LiveFilter = %+v err=%v, want complete with 1 deleted (C)", dirRes2, err)
	}
	assertExists(stateChangeKeyDirectoryKey(keyC), false, "dir C fallback")
	assertExists(stateChangeKeyDirectoryKey(keyD), true, "dir D fallback")
	assertExists(stateChangeKeyDirectoryKey(keyE), true, "dir E fallback")

	// Re-running O(1) epoch prune when no expired v4 rows remain must be a zero-tombstone no-op.
	dropped, didRange, err := PruneStateChangePostingV4EpochsThrough(context.Background(), db, 140000)
	if err != nil || dropped != 0 || didRange {
		t.Fatalf("idempotent v4 epoch prune = (%d, %v, %v), want (0, false, nil)", dropped, didRange, err)
	}

	// Verify full offline PruneStaleStateChangePostingIndexThroughContext advances
	// cleanly across epochs 2 and 3 when prunedThrough = 250000.
	fullRes, err := PruneStaleStateChangePostingIndexThroughContext(context.Background(), db, 250000)
	if err != nil {
		t.Fatalf("full prune through 250000: %v", err)
	}
	if fullRes.PostingV4RangeDeletes != 1 || fullRes.PostingV4EpochsDropped != 1 || fullRes.DirectoryRowsDeleted != 2 {
		t.Fatalf("full prune through 250000 = %+v, want v4RangeDeletes=1 epochsDropped=1 (epoch 2) dirDeleted=2", fullRes)
	}
	assertExists(postD2Live, false, "postD2Live after full prune")
	assertExists(postE3, false, "postE3 after full prune")
	assertExists(stateChangeKeyDirectoryKey(keyE), false, "dir E after full prune")
}

func TestDirectHistoryMemTableBudget(t *testing.T) {
	if sz, stop := directHistoryMemTableBudget(128); sz != 32<<20 || stop != 0 {
		t.Fatalf("cache=128 MiB budget=(%d,%d), want (32 MiB, 0)", sz, stop)
	}
	if sz, stop := directHistoryMemTableBudget(511); sz != 32<<20 || stop != 0 {
		t.Fatalf("cache=511 MiB budget=(%d,%d), want (32 MiB, 0)", sz, stop)
	}
	if sz, stop := directHistoryMemTableBudget(512); sz != 64<<20 || stop != 5 {
		t.Fatalf("cache=512 MiB budget=(%d,%d), want (64 MiB, 5)", sz, stop)
	}
	if sz, stop := directHistoryMemTableBudget(1024); sz != 64<<20 || stop != 5 {
		t.Fatalf("cache=1024 MiB budget=(%d,%d), want (64 MiB, 5)", sz, stop)
	}
}

func TestTruncateStateChangePostingsAbove(t *testing.T) {
	db, err := NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Validation & no-op edge cases.
	if err := TruncateStateChangePostingsAbove(nil, 10, 20, [][sha256.Size]byte{{1}}); err == nil {
		t.Fatal("expected error for nil database")
	}
	if err := TruncateStateChangePostingsAbove(db, 10, 20, nil); err != nil {
		t.Fatalf("empty hashes error: %v", err)
	}
	if err := TruncateStateChangePostingsAbove(db, 20, 20, [][sha256.Size]byte{{1}}); err != nil {
		t.Fatalf("maxOrphanBlock == keepThrough error: %v", err)
	}
	if err := TruncateStateChangePostingsAbove(db, 20, 10, [][sha256.Size]byte{{1}}); err != nil {
		t.Fatalf("maxOrphanBlock < keepThrough error: %v", err)
	}

	makeHash := func(label string) ([]byte, [sha256.Size]byte) {
		lk := StateKVLatestCommitmentKey(common.Address{0x41, 0xf1}, 0, kvdomains.ContractStorage, []byte(label))
		return lk, stateChangePostingHash(lk)
	}
	putV4 := func(h [sha256.Size]byte, blocks ...uint64) []byte {
		enc, err := encodeStateChangePosting(blocks)
		if err != nil {
			t.Fatal(err)
		}
		k := stateChangePostingV4Key(h, blocks[0])
		if err := db.Put(k, enc); err != nil {
			t.Fatal(err)
		}
		return k
	}
	readDecoded := func(key []byte, first uint64) ([]uint64, bool) {
		t.Helper()
		has, err := db.Has(key)
		if err != nil {
			t.Fatal(err)
		}
		if !has {
			return nil, false
		}
		val, err := db.Get(key)
		if err != nil {
			t.Fatal(err)
		}
		blocks, err := decodeStateChangePosting(first, val)
		if err != nil {
			t.Fatal(err)
		}
		return blocks, true
	}

	// Target hash 1: mix of untouched, cross-boundary, singleton orphan, and packed orphan frames in V4 across epochs.
	lk1, h1 := makeHash("target-1")
	k1V4Untouched := putV4(h1, 1, 5, 10)
	k1V4Straddle := putV4(h1, 100, 65530, 65535)  // keepThrough=65530 -> [100, 65530]
	k1V4OrphanSingletonE0 := putV4(h1, 65532)     // deleted
	k1V4OrphanPackedE1 := putV4(h1, 65536, 70000) // epoch 1 -> deleted
	k1V4OrphanSparseE8 := putV4(h1, 8*StateChangePostingEpochBlocks+5)

	// Target hash 2: keepThrough boundary keeps only firstBlock (becomes singleton).
	lk2, h2 := makeHash("target-2")
	k2V4StraddleToSingle := putV4(h2, 65530, 65534) // -> [65530]

	// Unrelated hash 3: MUST NOT be modified even though it has blocks > keepThrough.
	_, h3 := makeHash("unrelated-3")
	k3V4Untouched := putV4(h3, 65530, 65535)
	k3V4OrphanKept := putV4(h3, 70000)

	// Test long-span (> 4 epochs, exercising epoch-jumping probe) and duplicate hash tolerance.
	maxOrphan := 8*StateChangePostingEpochBlocks + 100
	if err := TruncateStateChangePostingsAbove(db, 65530, maxOrphan, [][sha256.Size]byte{h1, h2, h1}); err != nil {
		t.Fatalf("TruncateStateChangePostingsAbove failed: %v", err)
	}

	assertFrame := func(label string, key []byte, first uint64, want []uint64) {
		t.Helper()
		got, exists := readDecoded(key, first)
		if want == nil {
			if exists {
				t.Fatalf("%s still exists with %v, want deleted", label, got)
			}
			return
		}
		if !exists || !slices.Equal(got, want) {
			t.Fatalf("%s = (%v, exists=%v), want %v", label, got, exists, want)
		}
	}

	assertFrame("k1V4Untouched", k1V4Untouched, 1, []uint64{1, 5, 10})
	assertFrame("k1V4Straddle", k1V4Straddle, 100, []uint64{100, 65530})
	assertFrame("k1V4OrphanSingletonE0", k1V4OrphanSingletonE0, 65532, nil)
	assertFrame("k1V4OrphanPackedE1", k1V4OrphanPackedE1, 65536, nil)
	assertFrame("k1V4OrphanSparseE8", k1V4OrphanSparseE8, 8*StateChangePostingEpochBlocks+5, nil)
	assertFrame("k2V4StraddleToSingle", k2V4StraddleToSingle, 65530, []uint64{65530})
	assertFrame("k3V4Untouched", k3V4Untouched, 65530, []uint64{65530, 65535})
	assertFrame("k3V4OrphanKept", k3V4OrphanKept, 70000, []uint64{70000})

	// Verify reader sees only the preserved blocks for lk1 and lk2.
	collect := func(lk []byte) []uint64 {
		var got []uint64
		if err := iterateStateChangePostingCandidatesContext(context.Background(), db, lk, 0, ^uint64(0), func(b uint64) (bool, error) {
			got = append(got, b)
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := collect(lk1); !slices.Equal(got, []uint64{1, 5, 10, 100, 65530}) {
		t.Fatalf("lk1 post-truncate candidates = %v", got)
	}
	if got := collect(lk2); !slices.Equal(got, []uint64{65530}) {
		t.Fatalf("lk2 post-truncate candidates = %v", got)
	}

	// Test keepThrough = 0 (short-span direct epoch loop) truncating block 0 frame and deleting > 0 frames.
	_, hZero := makeHash("keep-zero")
	kZeroV4 := putV4(hZero, 0, 5, 10)
	kZeroV4Orphan := putV4(hZero, 1, 2)
	if err := TruncateStateChangePostingsAbove(db, 0, 100, [][sha256.Size]byte{hZero}); err != nil {
		t.Fatalf("truncate keepThrough=0 failed: %v", err)
	}
	assertFrame("kZeroV4", kZeroV4, 0, []uint64{0})
	assertFrame("kZeroV4Orphan", kZeroV4Orphan, 1, nil)
}

type v4IterCountingDB struct {
	ethdb.KeyValueStore
	v4Iters int
}

func (db *v4IterCountingDB) NewIterator(prefix, start []byte) ethdb.Iterator {
	if bytes.HasPrefix(prefix, stateChangePostingV4Prefix) {
		db.v4Iters++
	}
	return db.KeyValueStore.NewIterator(prefix, start)
}

// TestIterateStateChangePostingCandidatesLazyCursorAdvance covers STORAGE-22:
// first-result callbacks stopping on epoch 0 across a 5-epoch window must open
// only 1 V4 epoch iterator (not eagerly advancing through epochs 1..4), while
// full multi-result V4 merges remain strictly increasing and complete.
func TestIterateStateChangePostingCandidatesLazyCursorAdvance(t *testing.T) {
	base := NewMemoryDatabase()
	latestKey := StateKVLatestCommitmentKey(common.Address{0x41, 0x55}, 0, kvdomains.ContractStorage, []byte("lazy-slot"))
	hash := stateChangePostingHash(latestKey)

	// Place a single hit in epoch 0 (block 100); epochs 1..4 are empty.
	valE0, err := encodeStateChangePosting([]uint64{100})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(stateChangePostingV4Key(hash, 100), valE0); err != nil {
		t.Fatal(err)
	}

	counter := &v4IterCountingDB{KeyValueStore: base}
	fromBlock := uint64(0)
	toBlock := 4*StateChangePostingEpochBlocks + 1000 // spans 5 epochs [0..4]
	var got []uint64
	if err := iterateStateChangePostingCandidatesContext(context.Background(), counter, latestKey, fromBlock, toBlock, func(blockNum uint64) (bool, error) {
		got = append(got, blockNum)
		return false, nil
	}); err != nil {
		t.Fatalf("first-result scan: %v", err)
	}
	if !slices.Equal(got, []uint64{100}) {
		t.Fatalf("first-result candidates = %v, want [100]", got)
	}
	if counter.v4Iters != 1 {
		t.Fatalf("v4 epoch iterators opened = %d, want 1 (lazy advance)", counter.v4Iters)
	}

	// Add multi-epoch V4 entries and verify ordering, deduplication, and completeness.
	valE0Extra, err := encodeStateChangePosting([]uint64{50, 100})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(stateChangePostingV4Key(hash, 50), valE0Extra); err != nil {
		t.Fatal(err)
	}
	valE1, err := encodeStateChangePosting([]uint64{70000, 80000})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(stateChangePostingV4Key(hash, 70000), valE1); err != nil {
		t.Fatal(err)
	}
	valE3, err := encodeStateChangePosting([]uint64{3*StateChangePostingEpochBlocks + 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(stateChangePostingV4Key(hash, 3*StateChangePostingEpochBlocks+5), valE3); err != nil {
		t.Fatal(err)
	}

	var merged []uint64
	if err := iterateStateChangePostingCandidatesContext(context.Background(), base, latestKey, fromBlock, toBlock, func(blockNum uint64) (bool, error) {
		merged = append(merged, blockNum)
		return true, nil
	}); err != nil {
		t.Fatalf("full merge scan: %v", err)
	}
	wantMerged := []uint64{50, 100, 70000, 80000, 3*StateChangePostingEpochBlocks + 5}
	if !slices.Equal(merged, wantMerged) {
		t.Fatalf("merged V4 candidates = %v, want %v", merged, wantMerged)
	}
}
