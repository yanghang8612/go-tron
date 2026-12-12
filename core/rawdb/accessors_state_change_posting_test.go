package rawdb

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"reflect"
	"slices"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestStateChangePostingEncodingRoundTripAndRejectsMalformed(t *testing.T) {
	blocks := make([]uint64, StateChangePostingFrameRows)
	for i := range blocks {
		blocks[i] = 10 + uint64(i*i+1)
	}
	encoded, err := encodeStateChangePosting(blocks)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeStateChangePosting(blocks[0], encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, blocks) {
		t.Fatalf("decoded blocks differ: got %v want %v", decoded, blocks)
	}
	for _, bad := range [][]byte{nil, {0xff, 1}, {stateChangePostingValueVersion, 0}, {stateChangePostingValueVersion, 2, 0}, {stateChangePostingValueVersion, 0x81, 0x02}} {
		if _, err := decodeStateChangePosting(1, bad); err == nil {
			t.Fatalf("accepted malformed posting %x", bad)
		}
	}
}

func TestStateChangePostingScratchParityAndQueryBounds(t *testing.T) {
	var scratch [StateChangePostingFrameRows]uint64
	for count := 1; count <= len(scratch); count++ {
		want := make([]uint64, count)
		for i := range want {
			want[i] = 17 + uint64(i*i+i)
		}
		encoded, err := encodeStateChangePosting(want)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeStateChangePostingInto(want[0], encoded, scratch[:0])
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("count %d: %v", count, err)
		}
		if &got[0] != &scratch[0] {
			t.Fatal("scratch was not reused")
		}
		if _, err := decodeStateChangePostingInto(want[0], append(encoded, 0), scratch[:0]); err == nil {
			t.Fatal("trailing bytes accepted")
		}
	}
	db := NewMemoryDatabase()
	defer db.Close()
	key := []byte("test/posting-range")
	hash := stateChangePostingHash(key)
	// Keep overlapping frames supported; no predecessor-only shortcut may
	// discard an earlier frame crossing the query's lower bound.
	for _, blocks := range [][]uint64{{1, 100}, {2, 3}, {101, 102}} {
		encoded, err := encodeStateChangePosting(blocks)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Put(stateChangePostingKey(hash, blocks[0]), encoded); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Put(stateChangePostingKey(hash, 200), []byte("bad beyond upper bound")); err != nil {
		t.Fatal(err)
	}
	var got []uint64
	if err := iterateStateChangePostingCandidatesContext(context.Background(), db, key, 99, 101, func(n uint64) (bool, error) { got = append(got, n); return true, nil }); err != nil || !slices.Equal(got, []uint64{100, 101}) {
		t.Fatalf("range %v: %v", got, err)
	}
	if err := iterateStateChangePostingCandidatesContext(context.Background(), db, key, 199, 200, func(uint64) (bool, error) { return true, nil }); err == nil {
		t.Fatal("in-range corruption hidden")
	}
}

func BenchmarkStateChangePostingFrameDecoding(b *testing.B) {
	blocks := make([]uint64, StateChangePostingFrameRows)
	for i := range blocks {
		blocks[i] = uint64(i*7 + 1)
	}
	value, err := encodeStateChangePosting(blocks)
	if err != nil {
		b.Fatal(err)
	}
	for _, reuse := range []bool{false, true} {
		name := "owning"
		if reuse {
			name = "query-scratch"
		}
		b.Run(name, func(b *testing.B) {
			var scratch [StateChangePostingFrameRows]uint64
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var dst []uint64
				if reuse {
					dst = scratch[:0]
				}
				got, err := decodeStateChangePostingInto(1, value, dst)
				if err != nil || got[len(got)-1] != blocks[len(blocks)-1] {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSingletonStateChangePostingValidation(t *testing.T) {
	value, err := encodeStateChangePosting([]uint64{17})
	if err != nil {
		t.Fatal(err)
	}
	if singleton, err := isSingletonStateChangePosting(17, value); err != nil || !singleton {
		t.Fatalf("singleton = %v, err = %v", singleton, err)
	}
	packed, err := encodeStateChangePosting([]uint64{17, 19})
	if err != nil {
		t.Fatal(err)
	}
	if singleton, err := isSingletonStateChangePosting(17, packed); err != nil || singleton {
		t.Fatalf("packed singleton = %v, err = %v", singleton, err)
	}
	for _, malformed := range [][]byte{
		append(append([]byte(nil), value...), 0),
		{stateChangePostingValueVersion, 2, 0},
	} {
		if _, err := isSingletonStateChangePosting(17, malformed); err == nil {
			t.Fatalf("accepted malformed singleton posting %x", malformed)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		singleton, err := isSingletonStateChangePosting(17, value)
		if err != nil || !singleton {
			t.Fatalf("singleton = %v, err = %v", singleton, err)
		}
	}); allocs != 0 {
		t.Fatalf("singleton posting validation allocated %.2f objects, want zero", allocs)
	}
}

func TestStateChangePostingDeduperIsExactAndResets(t *testing.T) {
	var d stateChangePostingDeduper
	hashes := make([][sha256.Size]byte, 16)
	for i := range hashes {
		hashes[i] = sha256.Sum256([]byte{byte(i)})
		if d.Seen(hashes[i]) {
			t.Fatalf("fresh hash %d reported as seen", i)
		}
	}
	for i := range hashes {
		if !d.Seen(hashes[i]) {
			t.Fatalf("repeated hash %d was not retained", i)
		}
	}
	d.Reset()
	for i := range hashes {
		if d.Seen(hashes[i]) {
			t.Fatalf("reset hash %d reported as seen", i)
		}
	}
}

func TestStateChangePostingLiveExactAndPrefix(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	owner := common.Address{common.AddressPrefixMainnet, 0x33}
	writePostingTestChange(t, db, owner, 1, "slot/a", true)
	writePostingTestChange(t, db, owner, 2, "slot/a", true)
	writePostingTestChange(t, db, owner, 4, "slot/b", true)
	if got := collectPostingTestBlocks(t, db, owner, []byte("slot/a")); !reflect.DeepEqual(got, []uint64{1, 2}) {
		t.Fatalf("exact blocks = %v", got)
	}
	seen := make(map[uint64]bool)
	if err := IterateStateDomainChangeBlocksByPrefix(db, owner, 0, kvdomains.ContractStorage, []byte("slot/"), func(blockNum uint64) (bool, error) {
		seen[blockNum] = true
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(seen, map[uint64]bool{1: true, 2: true, 4: true}) {
		t.Fatalf("prefix blocks = %v", seen)
	}
}

func TestStateChangePostingCollectorPacksFixed256FramesAndIsRerunnable(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	owner := common.Address{common.AddressPrefixMainnet, 0x55}
	collector, err := newStateChangePostingCollector(1, 300, etl.Options{TempDir: t.TempDir(), BufferLimit: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer collector.Close()
	for blockNum := uint64(1); blockNum <= 300; blockNum++ {
		change := writePostingTestChange(t, db, owner, blockNum, "slot", false)
		if err := collector.Collect(change); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := collector.Load(db, func() bool { return true }); !errors.Is(err, ErrStateHistoryIndexRebuildInterrupted) {
		t.Fatalf("interrupted load = %v", err)
	}
	result, err := collector.Load(db, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.SourceRows != 300 || result.DirectoryRows != 1 || result.PostingRows != 2 {
		t.Fatalf("build result = %+v", result)
	}
	latestKey := StateKVLatestCommitmentKey(owner, 0, kvdomains.ContractStorage, []byte("slot"))
	it := db.NewIterator(stateChangePostingV4EpochHashPrefix(0, stateChangePostingHash(latestKey)), nil)
	defer it.Release()
	var sizes []int
	for it.Next() {
		first := binary.BigEndian.Uint64(it.Key()[len(it.Key())-8:])
		blocks, err := decodeStateChangePosting(first, it.Value())
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, len(blocks))
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sizes, []int{256, 44}) {
		t.Fatalf("frame sizes = %v", sizes)
	}
}

func TestStateChangePostingHashCandidateRequiresOriginalKeyMatch(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	owner := common.Address{common.AddressPrefixMainnet, 0x44}
	writePostingTestChange(t, db, owner, 7, "other", true)
	targetLatest := StateKVLatestCommitmentKey(owner, 0, kvdomains.ContractStorage, []byte("target"))
	value, err := encodeStateChangePosting([]uint64{7})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put(stateChangePostingKey(stateChangePostingHash(targetLatest), 7), value); err != nil {
		t.Fatal(err)
	}
	if got := collectPostingTestBlocks(t, db, owner, []byte("target")); len(got) != 0 {
		t.Fatalf("false hash candidates escaped collision check: %v", got)
	}
}

func TestPruneStaleStateChangePostingIndexDeletesOnlyFullyStaleFrames(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	owner := common.Address{common.AddressPrefixMainnet, 0x66}
	collector, err := newStateChangePostingCollector(1, 2, etl.Options{TempDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	for blockNum := uint64(1); blockNum <= 2; blockNum++ {
		change := writePostingTestChange(t, db, owner, blockNum, "slot", false)
		if err := collector.Collect(change); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := collector.Load(db, nil); err != nil {
		t.Fatal(err)
	}
	collector.Close()
	if err := DeleteStateDomainChanges(db, 1); err != nil {
		t.Fatal(err)
	}
	stats, err := PruneStaleStateChangePostingIndex(db)
	if err != nil || stats.PostingRowsDeleted != 0 {
		t.Fatalf("mixed frame prune = (%+v,%v)", stats, err)
	}
	if err := DeleteStateDomainChanges(db, 2); err != nil {
		t.Fatal(err)
	}
	stats, err = PruneStaleStateChangePostingIndex(db)
	if err != nil || stats.PostingRowsDeleted != 1 || stats.DirectoryRowsDeleted != 1 {
		t.Fatalf("stale frame prune = (%+v,%v)", stats, err)
	}
}

func TestPruneStaleStateChangePostingIndexThroughContextHonorsCancellation(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stats, err := PruneStaleStateChangePostingIndexThroughContext(ctx, db, 100)
	if !errors.Is(err, context.Canceled) || stats != (StateChangePostingPruneResult{}) {
		t.Fatalf("canceled sweep = (%+v,%v), want zero/context.Canceled", stats, err)
	}
}

func TestPruneStaleStateChangePostingIndexThroughUsesLiveHashDirectory(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	owner := common.Address{common.AddressPrefixMainnet, 0x67}
	stale := writePostingTestChange(t, db, owner, 1, "stale", false)
	stale2 := writePostingTestChange(t, db, owner, 2, "stale", false)
	live := writePostingTestChange(t, db, owner, 3, "live", false)
	collector, err := newStateChangePostingCollector(1, 3, etl.Options{TempDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer collector.Close()
	if err := collector.Collect(stale); err != nil {
		t.Fatal(err)
	}
	if err := collector.Collect(stale2); err != nil {
		t.Fatal(err)
	}
	if err := collector.Collect(live); err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Load(db, nil); err != nil {
		t.Fatal(err)
	}
	if err := DeleteStateDomainChanges(db, stale.BlockNum); err != nil {
		t.Fatal(err)
	}
	if err := DeleteStateDomainChanges(db, stale2.BlockNum); err != nil {
		t.Fatal(err)
	}
	countingDB := &stateChangePostingIteratorCountingDB{KeyValueStore: db}
	var phases []string
	stats, err := PruneStaleStateChangePostingIndexThroughContextWithProgress(
		context.Background(),
		countingDB,
		2,
		func(progress StateChangePostingPruneProgress) {
			phases = append(phases, progress.Phase)
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if stats.PostingRowsScanned != 2 || stats.PostingRowsDeleted != 1 || stats.DirectoryRowsScanned != 2 || stats.DirectoryRowsDeleted != 1 {
		t.Fatalf("watermark prune stats = %+v", stats)
	}
	if countingDB.iterators != 3 {
		t.Fatalf("watermark prune iterators = %d, want v3 posting + v4 posting + directory", countingDB.iterators)
	}
	if !slices.Contains(phases, "postings-complete") || !slices.Contains(phases, "directory-complete") {
		t.Fatalf("progress phases = %v", phases)
	}
	staleLatest := mustStateDomainChangeLatestKey(t, stale)
	if ok, err := db.Has(stateChangeKeyDirectoryKey(staleLatest)); err != nil || ok {
		t.Fatalf("stale directory survived: ok=%v err=%v", ok, err)
	}
	liveLatest := mustStateDomainChangeLatestKey(t, live)
	if ok, err := db.Has(stateChangeKeyDirectoryKey(liveLatest)); err != nil || !ok {
		t.Fatalf("live directory missing: ok=%v err=%v", ok, err)
	}
	if got := collectPostingTestBlocks(t, db, owner, []byte("live")); !reflect.DeepEqual(got, []uint64{3}) {
		t.Fatalf("live posting blocks = %v", got)
	}
}

type stateChangePostingIteratorCountingDB struct {
	ethdb.KeyValueStore
	iterators uint64
}

func (db *stateChangePostingIteratorCountingDB) NewIterator(prefix, start []byte) ethdb.Iterator {
	db.iterators++
	return db.KeyValueStore.NewIterator(prefix, start)
}

func TestPosting256SelectionRecordsFullMainnetBenchmark(t *testing.T) {
	const currentBytes = uint64(30_435_403_003)
	const posting256Bytes = uint64(14_999_336_550)
	const posting1024Bytes = uint64(14_950_447_871)
	if StateChangePostingFrameRows != 256 {
		t.Fatalf("production frame = %d", StateChangePostingFrameRows)
	}
	if saved := currentBytes - posting256Bytes; saved != 15_436_066_453 {
		t.Fatalf("posting-256 savings = %d", saved)
	}
	if marginal := posting256Bytes - posting1024Bytes; marginal != 48_888_679 {
		t.Fatalf("256-to-1024 marginal savings = %d", marginal)
	}
}

func writePostingTestChange(t *testing.T, db ethdb.KeyValueStore, owner common.Address, blockNum uint64, key string, indexed bool) *StateDomainChange {
	t.Helper()
	change := &StateDomainChange{BlockNum: blockNum, TxNum: blockNum, Seq: 1, FlatDomain: StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte(key), PrevExists: true, Prev: []byte("before")}
	var err error
	if indexed {
		err = WriteStateDomainChange(db, change)
	} else {
		err = WriteStateDomainChangeRow(db, change)
	}
	if err != nil {
		t.Fatal(err)
	}
	return change
}

func collectPostingTestBlocks(t *testing.T, db ethdb.KeyValueStore, owner common.Address, key []byte) []uint64 {
	t.Helper()
	var blocks []uint64
	if err := IterateStateDomainChangeBlocks(db, owner, 0, kvdomains.ContractStorage, key, func(blockNum uint64) (bool, error) {
		blocks = append(blocks, blockNum)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	return blocks
}

func TestIterateStateChangePostingCandidatesDeduplicatesOverlappingFrames(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	owner := common.Address{common.AddressPrefixMainnet, 0x79}
	// Simulate live gossip singleton posting rows at blocks 2, 3, 5, 7.
	c2 := writePostingTestChange(t, db, owner, 2, "slot", true)
	c3 := writePostingTestChange(t, db, owner, 3, "slot", true)
	c5 := writePostingTestChange(t, db, owner, 5, "slot", true)
	_ = writePostingTestChange(t, db, owner, 7, "slot", true)

	// Simulate steady-state ETL repacking solidified blocks [2..5] into one
	// packed frame at key(hash, 2) while earlier singletons at 3 and 5 remain.
	collector, err := newStateChangePostingCollector(2, 5, etl.Options{TempDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer collector.Close()
	for _, change := range []*StateDomainChange{c2, c3, c5} {
		if err := collector.Collect(change); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := collector.Load(db, nil); err != nil {
		t.Fatal(err)
	}

	latestKey := mustStateDomainChangeLatestKey(t, c2)
	collectRange := func(from, to uint64) []uint64 {
		var got []uint64
		if err := iterateStateChangePostingCandidatesContext(context.Background(), db, latestKey, from, to, func(blockNum uint64) (bool, error) {
			got = append(got, blockNum)
			return true, nil
		}); err != nil {
			t.Fatalf("iterate [%d,%d]: %v", from, to, err)
		}
		return got
	}

	if got := collectRange(1, 10); !reflect.DeepEqual(got, []uint64{2, 3, 5, 7}) {
		t.Fatalf("full range candidates = %v, want [2 3 5 7]", got)
	}
	if got := collectRange(3, 10); !reflect.DeepEqual(got, []uint64{3, 5, 7}) {
		t.Fatalf("mid-frame start candidates = %v, want [3 5 7]", got)
	}
	if got := collectRange(4, 6); !reflect.DeepEqual(got, []uint64{5}) {
		t.Fatalf("interior window candidates = %v, want [5]", got)
	}
}

func TestIterateStateChangePostingOverlappingFramesV3V4AndMixed(t *testing.T) {
	putFrame := func(t *testing.T, db ethdb.KeyValueStore, hash [sha256.Size]byte, v4 bool, blocks []uint64) {
		t.Helper()
		enc, err := encodeStateChangePosting(blocks)
		if err != nil {
			t.Fatal(err)
		}
		var key []byte
		if v4 {
			key = stateChangePostingV4Key(hash, blocks[0])
		} else {
			key = stateChangePostingKey(hash, blocks[0])
		}
		if err := db.Put(key, enc); err != nil {
			t.Fatal(err)
		}
	}

	modes := []struct {
		name      string
		frame1V4  bool
		frame2V4  bool
	}{
		{name: "v3-only", frame1V4: false, frame2V4: false},
		{name: "v4-only", frame1V4: true, frame2V4: true},
		{name: "mixed-v3-stale-v4-new", frame1V4: false, frame2V4: true},
		{name: "mixed-v4-stale-v3-new", frame1V4: true, frame2V4: false},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			for _, block120Exists := range []bool{false, true} {
				sub := "orphan-120-absent"
				if block120Exists {
					sub = "canonical-40-and-120-both-exist"
				}
				t.Run(sub, func(t *testing.T) {
					db := NewMemoryDatabase()
					defer db.Close()
					owner := common.Address{0x41, 0x7a}
					const slot = "overlap-slot"

					c10 := writePostingTestChange(t, db, owner, 10, slot, false)
					_ = writePostingTestChange(t, db, owner, 40, slot, false)
					if block120Exists {
						_ = writePostingTestChange(t, db, owner, 120, slot, false)
					}
					latestKey := mustStateDomainChangeLatestKey(t, c10)
					hash := stateChangePostingHash(latestKey)

					// Frame 1: [10, 120] (pre-unwind packed frame), Frame 2: [40] (post-unwind canonical block).
					putFrame(t, db, hash, tc.frame1V4, []uint64{10, 120})
					putFrame(t, db, hash, tc.frame2V4, []uint64{40})
					if err := WriteStageProgressWithHash(db, StageStateHistoryIndex, 130, common.Hash{0x13}); err != nil {
						t.Fatal(err)
					}

					// Raw posting candidates must be strictly ascending.
					collectCandidates := func(from, to uint64) []uint64 {
						var got []uint64
						if err := iterateStateChangePostingCandidatesContext(context.Background(), db, latestKey, from, to, func(b uint64) (bool, error) {
							got = append(got, b)
							return true, nil
						}); err != nil {
							t.Fatalf("candidates [%d,%d]: %v", from, to, err)
						}
						return got
					}
					if got := collectCandidates(11, 100); !slices.Equal(got, []uint64{40}) {
						t.Fatalf("candidates [11,100] = %v, want [40]", got)
					}
					if got := collectCandidates(11, 130); !slices.Equal(got, []uint64{40, 120}) {
						t.Fatalf("candidates [11,130] = %v, want [40 120]", got)
					}

					// Authoritative changeset blocks must match canonical existence in strictly ascending order.
					wantBlocks := []uint64{10, 40}
					if block120Exists {
						wantBlocks = []uint64{10, 40, 120}
					}
					if got := collectPostingTestBlocks(t, db, owner, []byte(slot)); !slices.Equal(got, wantBlocks) {
						t.Fatalf("canonical blocks = %v, want %v", got, wantBlocks)
					}

					// Earliest-change queries for (10, 100] and (10, 130] must both yield block 40.
					for _, head := range []uint64{100, 130} {
						got, err := ReadFirstStateDomainChangeByKeyBlockRange(db, 10, head, 10, head, StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, []byte(slot))
						if err != nil || got == nil || got.BlockNum != 40 {
							t.Fatalf("first change (10,%d] = (%+v, %v), want block 40", head, got, err)
						}
					}
					// Query (40, 130] must yield block 120 iff block 120 exists on the new chain.
					gotAfter40, err := ReadFirstStateDomainChangeByKeyBlockRange(db, 40, 130, 40, 130, StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, []byte(slot))
					if err != nil {
						t.Fatalf("first change (40,130]: %v", err)
					}
					if block120Exists {
						if gotAfter40 == nil || gotAfter40.BlockNum != 120 {
							t.Fatalf("first change (40,130] = %+v, want block 120", gotAfter40)
						}
					} else if gotAfter40 != nil {
						t.Fatalf("first change (40,130] = %+v, want nil", gotAfter40)
					}
				})
			}
		})
	}
}

func TestIterateStateChangePostingMultiFrameChainsDuplicatesAndCorruptTail(t *testing.T) {
	for _, isV4 := range []bool{false, true} {
		name := "v3"
		if isV4 {
			name = "v4"
		}
		t.Run(name, func(t *testing.T) {
			db := NewMemoryDatabase()
			defer db.Close()
			latestKey := []byte("posting-chain-key-" + name)
			hash := stateChangePostingHash(latestKey)

			put := func(blocks []uint64) {
				enc, err := encodeStateChangePosting(blocks)
				if err != nil {
					t.Fatal(err)
				}
				var key []byte
				if isV4 {
					key = stateChangePostingV4Key(hash, blocks[0])
				} else {
					key = stateChangePostingKey(hash, blocks[0])
				}
				if err := db.Put(key, enc); err != nil {
					t.Fatal(err)
				}
			}

			// Multi-frame overlapping chain with duplicate block heights across frames.
			put([]uint64{0, 10, 40, 120})
			put([]uint64{10, 80})
			put([]uint64{20, 40, 80})
			put([]uint64{30, 60})
			put([]uint64{40})
			put([]uint64{50, 90})
			put([]uint64{150, 200})
			// Corrupt frame strictly above toBlock for bounded queries.
			var corruptKey []byte
			if isV4 {
				corruptKey = stateChangePostingV4Key(hash, 300)
			} else {
				corruptKey = stateChangePostingKey(hash, 300)
			}
			if err := db.Put(corruptKey, []byte("corrupt-beyond-upper-bound")); err != nil {
				t.Fatal(err)
			}

			collect := func(from, to uint64) []uint64 {
				t.Helper()
				var got []uint64
				if err := iterateStateChangePostingCandidatesContext(context.Background(), db, latestKey, from, to, func(b uint64) (bool, error) {
					got = append(got, b)
					return true, nil
				}); err != nil {
					t.Fatalf("iterate [%d,%d]: %v", from, to, err)
				}
				return got
			}

			if got := collect(0, 250); !slices.Equal(got, []uint64{0, 10, 20, 30, 40, 50, 60, 80, 90, 120, 150, 200}) {
				t.Fatalf("[0,250] = %v", got)
			}
			if got := collect(11, 100); !slices.Equal(got, []uint64{20, 30, 40, 50, 60, 80, 90}) {
				t.Fatalf("[11,100] = %v", got)
			}
			if got := collect(15, 55); !slices.Equal(got, []uint64{20, 30, 40, 50}) {
				t.Fatalf("[15,55] = %v", got)
			}
			if got := collect(40, 40); !slices.Equal(got, []uint64{40}) {
				t.Fatalf("[40,40] = %v", got)
			}
			if got := collect(81, 120); !slices.Equal(got, []uint64{90, 120}) {
				t.Fatalf("[81,120] = %v", got)
			}
			// In-range corruption at 300 must surface an error when toBlock >= 300.
			if err := iterateStateChangePostingCandidatesContext(context.Background(), db, latestKey, 250, 300, func(uint64) (bool, error) { return true, nil }); err == nil {
				t.Fatal("expected decode error for in-range corrupt frame at 300")
			}
		})
	}
}

func TestStateChangePostingDisjointFramesStayOnZeroAllocFastPath(t *testing.T) {
	db := NewMemoryDatabase()
	defer db.Close()
	latestKey := []byte("posting-disjoint-fast-path")
	hash := stateChangePostingHash(latestKey)

	for f := uint64(0); f < 5; f++ {
		blocks := make([]uint64, 10)
		for i := range blocks {
			blocks[i] = f*100 + uint64(i) + 1
		}
		enc, err := encodeStateChangePosting(blocks)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Put(stateChangePostingKey(hash, blocks[0]), enc); err != nil {
			t.Fatal(err)
		}
		if err := db.Put(stateChangePostingV4Key(hash, blocks[0]), enc); err != nil {
			t.Fatal(err)
		}
	}

	v3 := newStateChangePostingV3Cursor(context.Background(), db, hash, 1, 1000)
	defer v3.Close()
	var count3 int
	for {
		_, ok, err := v3.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		count3++
	}
	if count3 != 50 || v3.merger.extra != nil {
		t.Fatalf("v3 disjoint fast path: count=%d extra=%v", count3, v3.merger.extra)
	}

	v4 := newStateChangePostingV4Cursor(context.Background(), db, hash, 1, 1000)
	defer v4.Close()
	var count4 int
	for {
		_, ok, err := v4.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		count4++
	}
	if count4 != 50 || v4.merger.extra != nil {
		t.Fatalf("v4 disjoint fast path: count=%d extra=%v", count4, v4.merger.extra)
	}
}
