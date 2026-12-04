package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func storageRoutingTestSlot(id uint64) []byte {
	var slot [32]byte
	binary.BigEndian.PutUint64(slot[24:], id)
	return slot[:]
}

func storageRoutingTestChange(tx uint64, owner common.Address, slot []byte, prev string) *rawdb.StateDomainChange {
	return &rawdb.StateDomainChange{
		BlockNum:   tx,
		BlockHash:  common.Hash{byte(tx), byte(tx >> 8)},
		TxNum:      tx,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 1,
		Domain:     kvdomains.ContractStorage,
		Key:        append([]byte(nil), slot...),
		PrevExists: true,
		Prev:       []byte(prev),
	}
}

func writeStorageRoutingTestSegment(t *testing.T, dir string, fromTx, toTx uint64, changes ...*rawdb.StateDomainChange) []SegmentRef {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	for tx := fromTx; tx <= toTx; tx++ {
		if err := rawdb.WriteStateTxRange(db, tx, common.Hash{byte(tx), byte(tx >> 8)}, tx, tx); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range changes {
		if err := rawdb.WriteStateDomainChange(db, c); err != nil {
			t.Fatal(err)
		}
	}
	built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTx, toTx, stateDomainChangeHistorySegmentPath(fromTx, toTx))
	if err != nil {
		t.Fatalf("build storage routing test segment [%d,%d]: %v", fromTx, toTx, err)
	}
	return built
}

func TestStorageHistoryRoutingShardedNewestFirstAndBucketMaskPrecision(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	usdt := coldBuilderOwner(0xAA)
	decimalsSlot := storageRoutingTestSlot(4)
	hotSlot := storageRoutingTestSlot(999)
	lateSlot := storageRoutingTestSlot(777) // written only at tx=116 (source idx 35 in shard [81..120] -> bucket 1!)

	var refs []SegmentRef
	for tx := uint64(1); tx <= 120; tx++ {
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(tx, usdt, hotSlot, fmt.Sprintf("hot-%d", tx)),
		}
		if tx == 1 {
			c := storageRoutingTestChange(tx, usdt, decimalsSlot, "6")
			c.Seq = 2
			changes = append(changes, c)
		}
		if tx == 116 {
			c := storageRoutingTestChange(tx, usdt, lateSlot, "late-val-116")
			c.Seq = 2
			changes = append(changes, c)
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	if err := PublishManifest(dir, NewManifest(1, 120, refs)); err != nil {
		t.Fatal(err)
	}

	policy := storageRoutingShardPolicy{
		maxSources:  40,
		targetRows:  1_000_000,
		targetBytes: 64 << 20,
	}

	// Build 6 passes of maxNew=20: newest-first chunking must build:
	//   Pass 1: [81..100]  (newest chunk start = 120-40+1 = 81)
	//   Pass 2: [81..120]  (append-only extend rightward, seals at 40 sources)
	//   Pass 3: [41..60]   (newest gap chunk start = 80-40+1 = 41)
	//   Pass 4: [41..80]   (append-only extend rightward, seals at 40 sources)
	//   Pass 5: [1..20]    (final gap chunk start = 1)
	//   Pass 6: [1..40]    (append-only extend rightward, seals at 40 sources)
	wantRanges := [][2]uint64{
		{81, 100},
		{81, 120},
		{41, 60},
		{41, 80},
		{1, 20},
		{1, 40},
	}
	for pass, want := range wantRanges {
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		ref, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 20, storageRoutingIdleDictionaryKeys, policy, true)
		if err != nil || !built {
			t.Fatalf("pass %d: built=%v err=%v", pass+1, built, err)
		}
		if ref.FromTxNum != want[0] || ref.ToTxNum != want[1] {
			t.Fatalf("pass %d: range=[%d..%d], want [%d..%d]", pass+1, ref.FromTxNum, ref.ToTxNum, want[0], want[1])
		}
		if _, err := NewAggregator(dir).Integrate(m.VisibleTxStart, m.VisibleTxEnd, []SegmentRef{ref}); err != nil {
			t.Fatalf("pass %d integrate: %v", pass+1, err)
		}
	}

	// Pass 7: fully covered, must return built=false.
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 20, storageRoutingIdleDictionaryKeys, policy, true); err != nil || built {
		t.Fatalf("pass 7 expected no-op, got built=%v err=%v", built, err)
	}

	shards := storageRoutingShards(manifestLookupView(m))
	if len(shards) != 3 {
		t.Fatalf("shards len = %d, want 3", len(shards))
	}
	for _, shard := range shards {
		if err := CheckStorageHistoryRouting(dir, shard); err != nil {
			t.Fatalf("CheckStorageHistoryRouting(%s): %v", shard.Path, err)
		}
	}

	// Verify bucketMask precision inside shard [81..120]:
	// lateSlot appeared ONLY at tx=116 (source index 35 -> bucket 1 = 1<<1 = 0x2).
	// Querying candidates for lateSlot over [81..120] must skip all 32 sources in
	// bucket 0 (indices 0..31 -> tx 81..112) and retain ONLY bucket 1 (indices 32..35 -> tx 113..116,
	// since tx 117..120 also exceed maxTxNum=116!).
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	mView := manifestLookupView(m)
	storSet, err := openStorageHistoryRoutingSet(ctx, dir, mView, 1, 120, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer storSet.Close()

	// 1. decimalsSlot from tx 50..120 -> ZERO candidates despite USDT writing hotSlot in every tx!
	decQuery := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: usdt, Generation: 1, Domain: kvdomains.ContractStorage, Key: decimalsSlot}
	decLookup := stateDomainChangeBinaryAccessorLookupKey(decQuery.FlatDomain, decQuery.Owner, decQuery.Generation, decQuery.Domain, decQuery.Key)
	decCands, err := historyCandidatesWithRoutes(ctx, dir, mView, 50, 120, []historyCandidateQuery{{query: decQuery, lookup: decLookup}}, nil, nil, nil, storSet, nil, make(historyCandidateRoutes))
	if err != nil {
		t.Fatal(err)
	}
	if len(decCands) != 0 {
		t.Fatalf("decimalsSlot [50..120] candidates = %d, want 0", len(decCands))
	}

	// 2. lateSlot from tx 81..120 -> ONLY tx 113..116 (4 segments: bucket 1 capped by maxTxNum=116).
	lateQuery := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: usdt, Generation: 1, Domain: kvdomains.ContractStorage, Key: lateSlot}
	lateLookup := stateDomainChangeBinaryAccessorLookupKey(lateQuery.FlatDomain, lateQuery.Owner, lateQuery.Generation, lateQuery.Domain, lateQuery.Key)
	lateCands, err := historyCandidatesWithRoutes(ctx, dir, mView, 81, 120, []historyCandidateQuery{{query: lateQuery, lookup: lateLookup}}, nil, nil, nil, storSet, nil, make(historyCandidateRoutes))
	if err != nil {
		t.Fatal(err)
	}
	if len(lateCands) != 4 {
		t.Fatalf("lateSlot [81..120] candidates = %d, want 4 (bucket 1 up to maxTxNum=116)", len(lateCands))
	}
	if mView.Segments[lateCands[0].row].FromTxNum != 113 || mView.Segments[lateCands[3].row].ToTxNum != 116 {
		t.Fatalf("lateSlot candidate range = [%d..%d], want [113..116]", mView.Segments[lateCands[0].row].FromTxNum, mView.Segments[lateCands[3].row].ToTxNum)
	}

	// 3. End-to-end authoritative reads through Manager + ImmutableReadCache under concurrency (-race).
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := mgr.FirstStateDomainChangesContext(ctx, 50, 120, []StateHistoryQuery{decQuery, lateQuery})
			if err != nil {
				t.Errorf("FirstStateDomainChangesContext: %v", err)
				return
			}
			if res[0] != nil {
				t.Errorf("decimalsSlot [50..120] got %+v, want nil", res[0])
			}
			if res[1] == nil || res[1].TxNum != 116 || !bytes.Equal(res[1].Prev, []byte("late-val-116")) {
				t.Errorf("lateSlot [50..120] got %+v, want tx=116 late-val-116", res[1])
			}
		}()
	}
	wg.Wait()

	stats := cache.Stats()
	if stats.StorageMisses == 0 || stats.StorageHits == 0 || stats.StoragePageHits == 0 || stats.StorageOpenFDs > 3 {
		t.Fatalf("unexpected storage cache stats: %+v", stats)
	}
}

func TestStorageHistoryRoutingInteriorCompactionRebuildsExactBucketMask(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	owner := coldBuilderOwner(0xBB)
	slotA := storageRoutingTestSlot(10)
	slotB := storageRoutingTestSlot(20)

	var refs []SegmentRef
	for tx := uint64(1); tx <= 8; tx++ {
		slot := slotA
		if tx >= 5 {
			slot = slotB
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx,
			storageRoutingTestChange(tx, owner, slot, fmt.Sprintf("v-%d", tx)))...)
	}
	if err := PublishManifest(dir, NewManifest(1, 8, refs)); err != nil {
		t.Fatal(err)
	}

	// Build initial shard covering all 8 segments.
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	ref1, built, err := BuildStorageHistoryRoutingContext(ctx, dir, m, 16)
	if err != nil || !built {
		t.Fatalf("initial build: built=%v err=%v", built, err)
	}
	if _, err := NewAggregator(dir).Integrate(1, 8, []SegmentRef{ref1}); err != nil {
		t.Fatal(err)
	}

	// Compact segments inside the shard (merges [1..8] into a single step=8 segment).
	comp, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, CompactionConfig{MaxSteps: 8, DeleteObsolete: false})
	if err != nil || !comp.Merged {
		t.Fatalf("compact: %+v err=%v", comp, err)
	}

	// Priority 3 must detect uncovered compacted source, rebuild cleanly without
	// stale append-only indices, and pass strict verification.
	m2, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	ref2, built, err := BuildStorageHistoryRoutingContext(ctx, dir, m2, 16)
	if err != nil || !built {
		t.Fatalf("post-compaction rebuild: built=%v err=%v", built, err)
	}
	if _, err := NewAggregator(dir).Integrate(1, 8, []SegmentRef{ref2}); err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, ref2); err != nil {
		t.Fatalf("CheckStorageHistoryRouting after compaction: %v", err)
	}

	// Verify retired routing verification & cleanup handles SegmentStorageHistoryRouting.
	m3, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyActiveHistoryRoutingForRetiredContext(ctx, dir, m3, []SegmentRef{ref1}); err != nil {
		t.Fatalf("VerifyActiveHistoryRoutingForRetiredContext: %v", err)
	}
	pruned, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{})
	if err != nil || pruned.FilesDeleted != 1 {
		t.Fatalf("pruneRetiredHistoryRoutingContext = %+v err=%v, want 1 deleted", pruned, err)
	}
	if _, err := os.Stat(filepath.Join(dir, ref1.Path)); !os.IsNotExist(err) {
		t.Fatalf("retired storage-routing file %s still exists: %v", ref1.Path, err)
	}
}

func TestStorageHistoryRoutingZeroRowPreTVMShardAndTamperDetection(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Pre-TVM segments with only account changes (0 ContractStorage rows).
	var refs []SegmentRef
	for tx := uint64(1); tx <= 4; tx++ {
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx,
			binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("acct-%d", tx)))...)
	}
	if err := PublishManifest(dir, NewManifest(1, 4, refs)); err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	ref, built, err := BuildStorageHistoryRoutingContext(ctx, dir, m, 16)
	if err != nil || !built || ref.Rows != 0 {
		t.Fatalf("zero-row build: ref=%+v built=%v err=%v", ref, built, err)
	}
	if _, err := NewAggregator(dir).Integrate(1, 4, []SegmentRef{ref}); err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, ref); err != nil {
		t.Fatalf("CheckStorageHistoryRouting(0 rows): %v", err)
	}

	// Tamper with a metadata byte -> open must reject with errStorageRoutingCorrupt.
	p := filepath.Join(dir, ref.Path)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(p, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openStorageHistoryRouting(ctx, dir, ref); err == nil {
		t.Fatal("expected tamper error on corrupted storage-routing metadata")
	}
}
