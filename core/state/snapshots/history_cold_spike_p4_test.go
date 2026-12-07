package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func buildStorageRoutingSingleSegShards(t *testing.T, dir string, m *Manifest, shardMaxSources int) *Manifest {
	t.Helper()
	policy := storageRoutingShardPolicy{
		maxSources:  shardMaxSources,
		targetRows:  1_000_000,
		targetBytes: 64 << 20,
	}
	ctx := context.Background()
	for {
		ref, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, shardMaxSources, storageRoutingIdleDictionaryKeys, policy, true)
		if err != nil {
			t.Fatalf("build storage routing shard: %v", err)
		}
		if !built {
			return m
		}
		m, err = NewAggregator(dir).Integrate(m.VisibleTxStart, m.VisibleTxEnd, []SegmentRef{ref})
		if err != nil {
			t.Fatalf("integrate storage routing shard: %v", err)
		}
	}
}

func buildAccountRoutingShardsWithPolicy(t *testing.T, dir string, m *Manifest, shardMaxSources int) *Manifest {
	t.Helper()
	policy := accountRoutingShardPolicy{
		maxSources:  shardMaxSources,
		targetRows:  1_000_000,
		targetBytes: 64 << 20,
	}
	ctx := context.Background()
	for {
		ref, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, shardMaxSources, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, policy, true)
		if err != nil {
			t.Fatalf("build account routing shard: %v", err)
		}
		if !built {
			return m
		}
		m, err = NewAggregator(dir).Integrate(m.VisibleTxStart, m.VisibleTxEnd, []SegmentRef{ref})
		if err != nil {
			t.Fatalf("integrate account routing shard: %v", err)
		}
	}
}

func TestP4StorageRoutingCacheRetainsOver64ShardsAndWaveEarlyExit(t *testing.T) {
	const totalShards = 80
	dir := t.TempDir()
	ctx := context.Background()
	contract := coldBuilderOwner(0xC1)
	bgSlot := storageRoutingTestSlot(1000)
	hotSlot := storageRoutingTestSlot(1)
	midSlot := storageRoutingTestSlot(10)
	lateSlot := storageRoutingTestSlot(75)
	absentSlot1 := storageRoutingTestSlot(9001)
	absentSlot2 := storageRoutingTestSlot(9002)

	var refs []SegmentRef
	for tx := uint64(1); tx <= totalShards; tx++ {
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(tx, contract, bgSlot, fmt.Sprintf("bg-%d", tx)),
		}
		switch tx {
		case 1:
			c := storageRoutingTestChange(tx, contract, hotSlot, "hot-1")
			c.Seq = 2
			changes = append(changes, c)
		case 10:
			c := storageRoutingTestChange(tx, contract, midSlot, "mid-10")
			c.Seq = 2
			changes = append(changes, c)
		case 75:
			c := storageRoutingTestChange(tx, contract, lateSlot, "late-75")
			c.Seq = 2
			changes = append(changes, c)
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	m := NewManifest(1, totalShards, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	m = buildStorageRoutingSingleSegShards(t, dir, m, 1)
	shards := storageRoutingShards(manifestLookupView(m))
	if len(shards) != totalShards {
		t.Fatalf("storage shards = %d, want %d", len(shards), totalShards)
	}

	makeQuery := func(slot []byte) StateHistoryQuery {
		return StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      contract,
			Generation: 1,
			Domain:     kvdomains.ContractStorage,
			Key:        slot,
		}
	}
	hotQ := makeQuery(hotSlot)
	midQ := makeQuery(midSlot)
	lateQ := makeQuery(lateSlot)
	absentQ1 := makeQuery(absentSlot1)
	absentQ2 := makeQuery(absentSlot2)

	t.Run("Wave1EarlyExitNeverOpensLaterShards", func(t *testing.T) {
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

		res, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{hotQ})
		if err != nil {
			t.Fatalf("hotSlot query failed: %v", err)
		}
		if res[0] == nil || res[0].TxNum != 1 || !bytes.Equal(res[0].Prev, []byte("hot-1")) {
			t.Fatalf("hotSlot got %+v, want tx=1 hot-1", res[0])
		}
		stats := cache.Stats()
		wantWave0 := historyRoutingWaveSize(0)
		if stats.StorageMisses != uint64(wantWave0) || stats.StorageOpenFDs != wantWave0 {
			t.Fatalf("wave 1 early-exit opened too many shards: misses=%d openFDs=%d want=%d", stats.StorageMisses, stats.StorageOpenFDs, wantWave0)
		}
		// Prove pageWithDir avoided any redundant directory() cache hit on a cold
		// first lookup: each of the 4 shards did 1 dir read + 1 leaf read (2 misses, 0 hits).
		if stats.StoragePageHits != 0 || stats.StoragePageMisses != uint64(wantWave0*2) {
			t.Fatalf("unexpected page cache stats on first wave lookup (possible duplicate directory lookup): %+v", stats)
		}

		// Physically hide shards #4..#79 and prove an uncached pinned manager still
		// resolves hotSlot in shard #0 without touching shards past Wave 1.
		for i := wantWave0; i < len(shards); i++ {
			p := filepath.Join(dir, shards[i].Path)
			if err := os.Rename(p, p+".hidden"); err != nil {
				t.Fatal(err)
			}
		}
		defer func() {
			for i := wantWave0; i < len(shards); i++ {
				p := filepath.Join(dir, shards[i].Path)
				_ = os.Rename(p+".hidden", p)
			}
		}()

		pinned, err := OpenPinnedManager(dir, m)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := pinned.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{hotQ})
		if err != nil {
			t.Fatalf("uncached pinned manager touched shards past wave 1: %v", err)
		}
		if res2[0] == nil || res2[0].TxNum != 1 || !bytes.Equal(res2[0].Prev, []byte("hot-1")) {
			t.Fatalf("pinned hotSlot got %+v, want tx=1 hot-1", res2[0])
		}
	})

	t.Run("Wave2EarlyExitOpensExactly20Shards", func(t *testing.T) {
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

		res, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{midQ})
		if err != nil {
			t.Fatalf("midSlot query failed: %v", err)
		}
		if res[0] == nil || res[0].TxNum != 10 || !bytes.Equal(res[0].Prev, []byte("mid-10")) {
			t.Fatalf("midSlot got %+v, want tx=10 mid-10", res[0])
		}
		stats := cache.Stats()
		wantShards := historyRoutingWaveSize(0) + historyRoutingWaveSize(1) // 4 + 16 = 20
		if stats.StorageMisses != uint64(wantShards) || stats.StorageOpenFDs != wantShards {
			t.Fatalf("wave 2 early-exit opened %d shards (misses=%d), want %d", stats.StorageOpenFDs, stats.StorageMisses, wantShards)
		}
	})

	t.Run("StorLRURetains80ShardsWithZeroEvictionsAndFullHitRate", func(t *testing.T) {
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

		// Pass 1: absent key scans all 80 shards across expanding waves (4+16+32+28).
		res1, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{absentQ1})
		if err != nil {
			t.Fatalf("absentQ1 failed: %v", err)
		}
		if res1[0] != nil {
			t.Fatalf("absentQ1 = %+v, want nil", res1[0])
		}
		stats1 := cache.Stats()
		if stats1.StorageOpenFDs != totalShards {
			t.Fatalf("StorageOpenFDs = %d, want %d (>64 cap)", stats1.StorageOpenFDs, totalShards)
		}
		if stats1.StorageMisses != totalShards {
			t.Fatalf("StorageMisses = %d, want %d", stats1.StorageMisses, totalShards)
		}
		if stats1.Evictions != 0 {
			t.Fatalf("Evictions = %d, want 0", stats1.Evictions)
		}

		// Pass 2: second absent key must get 100% FD cache hit rate (0 new opens, 0 evictions).
		res2, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{absentQ2})
		if err != nil {
			t.Fatalf("absentQ2 failed: %v", err)
		}
		if res2[0] != nil {
			t.Fatalf("absentQ2 = %+v, want nil", res2[0])
		}
		stats2 := cache.Stats()
		if stats2.StorageMisses != stats1.StorageMisses {
			t.Fatalf("second pass incurred %d storage shard misses, want 0", stats2.StorageMisses-stats1.StorageMisses)
		}
		if stats2.StorageHits != stats1.StorageHits+totalShards {
			t.Fatalf("second pass StorageHits delta = %d, want %d", stats2.StorageHits-stats1.StorageHits, totalShards)
		}
		if stats2.Evictions != 0 {
			t.Fatalf("second pass Evictions = %d, want 0", stats2.Evictions)
		}

		// Pass 3: repeat absentQ2 without cold range cache to verify 100% page hit rate too.
		res3, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{absentQ2})
		if err != nil || res3[0] != nil {
			t.Fatalf("repeat absentQ2 = %+v err=%v", res3, err)
		}
		stats3 := cache.Stats()
		if stats3.StoragePageMisses != stats2.StoragePageMisses || stats3.StoragePageHits <= stats2.StoragePageHits {
			t.Fatalf("third pass did not hit storage page cache cleanly: before=%+v after=%+v", stats2, stats3)
		}
	})

	t.Run("ColdMaxTxCachedAndColdRangeCacheExactBounds", func(t *testing.T) {
		mView := manifestLookupView(m)
		tab := manifestHistorySources(mView)
		if tab == nil || !tab.coldMaxComputed || !tab.hasCold || tab.coldMaxTx != totalShards {
			t.Fatalf("cached coldMaxTx invalid: %+v", tab)
		}

		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())
		mgr.SetColdRangeCache(NewHistoryColdRangeCache())

		// Multi-key batch: hot (tx=1), mid (tx=10), late (tx=75), absent (nil).
		res, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{hotQ, midQ, lateQ, absentQ1})
		if err != nil {
			t.Fatalf("batch query failed: %v", err)
		}
		if res[0] == nil || res[0].TxNum != 1 || res[1] == nil || res[1].TxNum != 10 || res[2] == nil || res[2].TxNum != 75 || res[3] != nil {
			t.Fatalf("unexpected batch result: %+v", res)
		}
		before := cache.Stats()

		// Sub-range queries strictly covered by cached hit/absence proofs must resolve
		// purely from HistoryColdRangeCache without touching ImmutableReadCache.
		rHot, err := mgr.FirstStateDomainChangesContext(ctx, 1, 1, []StateHistoryQuery{hotQ})
		if err != nil || rHot[0] == nil || rHot[0].TxNum != 1 {
			t.Fatalf("cached hot sub-range = %+v err=%v", rHot, err)
		}
		rMidBefore, err := mgr.FirstStateDomainChangesContext(ctx, 1, 9, []StateHistoryQuery{midQ})
		if err != nil || rMidBefore[0] != nil {
			t.Fatalf("cached mid pre-hit absence = %+v err=%v", rMidBefore, err)
		}
		rAbs, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{absentQ1})
		if err != nil || rAbs[0] != nil {
			t.Fatalf("cached absent = %+v err=%v", rAbs, err)
		}
		after := cache.Stats()
		if after.StorageHits != before.StorageHits || after.StorageMisses != before.StorageMisses {
			t.Fatalf("cold range cache missed on covered sub-ranges: before=%+v after=%+v", before, after)
		}

		// Query strictly AFTER hotQ's hit (tx=2..80) must NOT reuse tx=1 hit and must prove absence.
		rHotAfter, err := mgr.FirstStateDomainChangesContext(ctx, 2, totalShards, []StateHistoryQuery{hotQ})
		if err != nil || rHotAfter[0] != nil {
			t.Fatalf("post-hit hotQ [2..80] = %+v err=%v, want nil", rHotAfter, err)
		}
	})
}

func TestP4AccountRoutingWaveEarlyExit(t *testing.T) {
	const totalShards = 25
	dir := t.TempDir()
	ctx := context.Background()
	hotOwner := coldBuilderOwner(0xA1)
	lateOwner := coldBuilderOwner(0xA2)
	absentOwner := coldBuilderOwner(0xA3)

	var refs []SegmentRef
	for tx := uint64(1); tx <= totalShards; tx++ {
		bgOwner := coldBuilderOwner(byte(0x10 + tx))
		changes := []*rawdb.StateDomainChange{
			{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      bgOwner,
				PrevExists: true,
				Prev:       []byte{byte(tx)},
			},
		}
		if tx == 1 {
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        2,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      hotOwner,
				PrevExists: true,
				Prev:       []byte("hot-acct"),
			})
		}
		if tx == 22 {
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        2,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      lateOwner,
				PrevExists: true,
				Prev:       []byte("late-acct"),
			})
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	m := NewManifest(1, totalShards, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	m = buildAccountRoutingShardsWithPolicy(t, dir, m, 1)
	shards := accountRoutingShards(manifestLookupView(m))
	if len(shards) != totalShards {
		t.Fatalf("account shards = %d, want %d", len(shards), totalShards)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	hotQ := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: hotOwner}
	res, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{hotQ})
	if err != nil {
		t.Fatalf("hot account query failed: %v", err)
	}
	if res[0] == nil || res[0].TxNum != 1 || !bytes.Equal(res[0].Prev, []byte("hot-acct")) {
		t.Fatalf("hot account got %+v, want tx=1", res[0])
	}
	stats := cache.Stats()
	wantWave0 := historyRoutingWaveSize(0)
	if stats.AccountMisses != uint64(wantWave0) || stats.AccountOpenFDs != wantWave0 {
		t.Fatalf("account wave 1 early-exit opened %d shards (misses=%d), want %d", stats.AccountOpenFDs, stats.AccountMisses, wantWave0)
	}

	// Query absent + late owner across all 25 shards to verify full wave completion.
	lateQ := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: lateOwner}
	absQ := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: absentOwner}
	res2, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalShards, []StateHistoryQuery{lateQ, absQ})
	if err != nil {
		t.Fatalf("late+absent account query failed: %v", err)
	}
	if res2[0] == nil || res2[0].TxNum != 22 || !bytes.Equal(res2[0].Prev, []byte("late-acct")) || res2[1] != nil {
		t.Fatalf("late+absent account got %+v", res2)
	}
	stats2 := cache.Stats()
	if stats2.AccountOpenFDs != totalShards {
		t.Fatalf("expected all %d account shards open after full miss, got %d", totalShards, stats2.AccountOpenFDs)
	}
}

func TestP4WaveParallelParityWithGapsMultiKeyAndCancellation(t *testing.T) {
	const totalTx = 26
	dir := t.TempDir()
	ctx := context.Background()

	contract := coldBuilderOwner(0xD1)
	acctA := coldBuilderOwner(0xD2)
	acctB := coldBuilderOwner(0xD3)
	acctAbsent := coldBuilderOwner(0xD4)

	slotPrefix := storageRoutingTestSlot(1) // hits at tx=2 (uncovered prefix)
	slotWave0 := storageRoutingTestSlot(2)  // hits at tx=5 (shard 0) and tx=20
	slotWave1 := storageRoutingTestSlot(3)  // hits at tx=13 (shard 4 -> wave 1)
	slotMidGap := storageRoutingTestSlot(4) // hits at tx=15 (uncovered middle gap)
	slotLate := storageRoutingTestSlot(5)   // hits at tx=21 (late shard)
	slotTail := storageRoutingTestSlot(6)   // hits at tx=25 (uncovered tail)
	slotAbsent := storageRoutingTestSlot(7) // never written

	permKey := []byte{0x01}
	sysKey := []byte("dp-key")

	var refs []SegmentRef
	for tx := uint64(1); tx <= totalTx; tx++ {
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(tx, contract, storageRoutingTestSlot(100+tx), fmt.Sprintf("fill-%d", tx)),
		}
		seq := uint64(2)
		add := func(c *rawdb.StateDomainChange) {
			c.BlockNum = tx
			c.BlockHash = common.Hash{byte(tx)}
			c.TxNum = tx
			c.Seq = seq
			seq++
			changes = append(changes, c)
		}
		switch tx {
		case 2:
			add(storageRoutingTestChange(tx, contract, slotPrefix, "prefix-2"))
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctA, PrevExists: true, Prev: []byte("acctA-2")})
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: acctA, Generation: 0, Domain: kvdomains.AccountPermissionAux, Key: permKey, PrevExists: true, Prev: []byte("permA-2")})
		case 5:
			add(storageRoutingTestChange(tx, contract, slotWave0, "wave0-5"))
		case 9:
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress, Generation: 0, Domain: kvdomains.SystemDynamicProperty, Key: sysKey, PrevExists: true, Prev: []byte("sys-9")})
		case 13:
			add(storageRoutingTestChange(tx, contract, slotWave1, "wave1-13"))
		case 15:
			add(storageRoutingTestChange(tx, contract, slotMidGap, "gap-15"))
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctB, PrevExists: true, Prev: []byte("acctB-15")})
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: acctB, PrevExists: true, Prev: binary.BigEndian.AppendUint64(nil, 1)})
		case 20:
			add(storageRoutingTestChange(tx, contract, slotWave0, "wave0-20"))
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctA, PrevExists: true, Prev: []byte("acctA-20")})
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: acctA, Generation: 0, Domain: kvdomains.AccountPermissionAux, Key: permKey, PrevExists: true, Prev: []byte("permA-20")})
		case 21:
			add(storageRoutingTestChange(tx, contract, slotLate, "late-21"))
		case 25:
			add(storageRoutingTestChange(tx, contract, slotTail, "tail-25"))
			add(&rawdb.StateDomainChange{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctB, PrevExists: true, Prev: []byte("acctB-25")})
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	baseManifest := NewManifest(1, totalTx, refs)
	if err := PublishManifest(dir, baseManifest); err != nil {
		t.Fatal(err)
	}
	oracle, err := OpenPinnedManager(dir, baseManifest)
	if err != nil {
		t.Fatal(err)
	}

	// Build storage-history-routing shards leaving:
	//   uncovered prefix [1..3],
	//   5 shards [4..5], [6..7], [8..9], [10..11], [12..13],
	//   uncovered middle gap [14..16],
	//   3 shards [17..18], [19..20], [21..22],
	//   uncovered tail [23..26].
	mView := manifestLookupView(baseManifest)
	sources, err := collectAccountRoutingSources(ctx, mView)
	if err != nil {
		t.Fatal(err)
	}
	storageRanges := [][2]uint64{
		{4, 5}, {6, 7}, {8, 9}, {10, 11}, {12, 13},
		{17, 18}, {19, 20}, {21, 22},
	}
	var routingRefs []SegmentRef
	for _, r := range storageRanges {
		ref, built, err := buildStorageHistoryRoutingShard(ctx, dir, sources, r[0], r[1], 16, nil, storageRoutingIdleDictionaryKeys, 1)
		if err != nil || !built {
			t.Fatalf("build storage shard [%d..%d]: built=%v err=%v", r[0], r[1], built, err)
		}
		routingRefs = append(routingRefs, ref)
	}
	// Build account-history-routing shards with different boundaries and gaps:
	// [1..4], [5..8], gap [9..10], [11..14], [15..18], gap [19..20], [21..24], tail [25..26].
	accountRanges := [][2]uint64{
		{1, 4}, {5, 8}, {11, 14}, {15, 18}, {21, 24},
	}
	for _, r := range accountRanges {
		ref, built, err := buildAccountHistoryRoutingShard(ctx, dir, sources, r[0], r[1], 16, nil, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, 1)
		if err != nil || !built {
			t.Fatalf("build account shard [%d..%d]: built=%v err=%v", r[0], r[1], built, err)
		}
		routingRefs = append(routingRefs, ref)
	}
	routedManifest, err := NewAggregator(dir).Integrate(1, totalTx, routingRefs)
	if err != nil {
		t.Fatal(err)
	}
	routedManifest = addSmallRoutingFixture(t, dir, routedManifest, 64)

	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotPrefix},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotWave0},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotWave1},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotMidGap},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotLate},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotTail},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotAbsent},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctA},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctB},
		{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: acctAbsent},
		{FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: acctB},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: acctA, Generation: 0, Domain: kvdomains.AccountPermissionAux, Key: permKey},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress, Generation: 0, Domain: kvdomains.SystemDynamicProperty, Key: sysKey},
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())
	uncached, err := OpenPinnedManager(dir, routedManifest)
	if err != nil {
		t.Fatal(err)
	}

	// Uncovered prefix early-exit: hitting slotPrefix at tx=2 (before shard #0
	// at [4..5]) must resolve in the prefix wave and open ZERO storage shards.
	prefixRes, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalTx, []StateHistoryQuery{queries[0]})
	if err != nil || prefixRes[0] == nil || prefixRes[0].TxNum != 2 {
		t.Fatalf("prefix hit = %+v err=%v, want tx=2", prefixRes, err)
	}
	if stats := cache.Stats(); stats.StorageMisses != 0 || stats.StorageOpenFDs != 0 {
		t.Fatalf("prefix hit opened storage shards unnecessarily: %+v", stats)
	}

	starts := []uint64{1, 2, 4, 6, 10, 14, 16, 20, 21, 24, 26}
	for _, from := range starts {
		wantBatch, err := oracle.FirstStateDomainChangesContext(ctx, from, totalTx, queries)
		if err != nil {
			t.Fatalf("oracle from=%d: %v", from, err)
		}
		gotCached, err := mgr.FirstStateDomainChangesContext(ctx, from, totalTx, queries)
		if err != nil {
			t.Fatalf("cached batch from=%d: %v", from, err)
		}
		if !reflect.DeepEqual(gotCached, wantBatch) {
			t.Fatalf("cached batch parity mismatch at from=%d:\ngot  %+v\nwant %+v", from, gotCached, wantBatch)
		}
		gotUncached, err := uncached.FirstStateDomainChangesContext(ctx, from, totalTx, queries)
		if err != nil {
			t.Fatalf("uncached batch from=%d: %v", from, err)
		}
		if !reflect.DeepEqual(gotUncached, wantBatch) {
			t.Fatalf("uncached batch parity mismatch at from=%d", from)
		}
		// Single-key queries must also match 100%.
		for qi, q := range queries {
			gotSingle, err := mgr.FirstStateDomainChangesContext(ctx, from, totalTx, []StateHistoryQuery{q})
			if err != nil {
				t.Fatalf("single query %d from=%d: %v", qi, from, err)
			}
			if !reflect.DeepEqual(gotSingle[0], wantBatch[qi]) {
				t.Fatalf("single query %d from=%d mismatch: got=%+v want=%+v", qi, from, gotSingle[0], wantBatch[qi])
			}
		}
	}

	// Concurrent multi-key race stress across 8 goroutines.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			from := starts[id%len(starts)]
			want, err := oracle.FirstStateDomainChangesContext(ctx, from, totalTx, queries)
			if err != nil {
				errCh <- err
				return
			}
			for range 5 {
				got, err := mgr.FirstStateDomainChangesContext(ctx, from, totalTx, queries)
				if err != nil {
					errCh <- err
					return
				}
				if !reflect.DeepEqual(got, want) {
					errCh <- fmt.Errorf("concurrent parity mismatch at from=%d", from)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Demand-order error deferral within Wave 0: corrupt shard #2 ([8..9]) while
	// shard #0 ([4..5]) is valid. Hitting slotWave0 at tx=5 must succeed, while
	// querying slotAbsent across [4..13] must report the shard #2 corruption error.
	storShards := storageRoutingShards(manifestLookupView(routedManifest))
	corruptPath := filepath.Join(dir, storShards[2].Path)
	origBytes, err := os.ReadFile(corruptPath)
	if err != nil {
		t.Fatal(err)
	}
	badBytes := bytes.Clone(origBytes)
	badBytes[len(badBytes)-1] ^= 0xFF
	if err := os.WriteFile(corruptPath, badBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.WriteFile(corruptPath, origBytes, 0o600) }()

	gotHit, err := uncached.FirstStateDomainChangesContext(ctx, 4, 13, []StateHistoryQuery{queries[1]})
	if err != nil {
		t.Fatalf("wave 0 hit exposed deferred error from later shard in same wave: %v", err)
	}
	if gotHit[0] == nil || gotHit[0].TxNum != 5 {
		t.Fatalf("wave 0 hit = %+v, want tx=5", gotHit[0])
	}
	if _, err := uncached.FirstStateDomainChangesContext(ctx, 4, 13, []StateHistoryQuery{queries[6]}); err == nil {
		t.Fatal("absent key reaching corrupt shard #2 did not report error")
	}
	if err := os.WriteFile(corruptPath, origBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// Context cancellation: pre-canceled and mid-wave cancellation must return context.Canceled cleanly.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, err := uncached.FirstStateDomainChangesContext(canceledCtx, 1, totalTx, queries); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled ctx err = %v, want context.Canceled", err)
	}
	midCancelCtx := historyCancelAfterChecks(t, 6)
	if _, err := uncached.FirstStateDomainChangesContext(midCancelCtx, 1, totalTx, queries); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-wave cancel err = %v, want context.Canceled", err)
	}
}

func TestP4LazyLoadBroadForContractStorage(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	contractA := coldBuilderOwner(0xE1)
	contractB := coldBuilderOwner(0xE2)
	slotHit := storageRoutingTestSlot(10)
	slotAbsent := storageRoutingTestSlot(99)

	var refs []SegmentRef
	for tx := uint64(1); tx <= 6; tx++ {
		owner := contractA
		if tx > 4 {
			// Segments 5..6 only touch contractB so broad system-routing proves
			// contractA absent in segments 5..6.
			owner = contractB
		}
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), fmt.Sprintf("v-%d", tx)),
		}
		if tx == 2 {
			c := storageRoutingTestChange(tx, contractA, slotHit, "hit-2")
			c.Seq = 2
			changes = append(changes, c)
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	base := NewManifest(1, 6, refs)
	if err := PublishManifest(dir, base); err != nil {
		t.Fatal(err)
	}
	// Add broad system-routing covering all 6 segments.
	withBroad := addRoutingFixture(t, dir, base, 6)
	broadRef := mustRoutingRef(t, withBroad)

	// Case A: storage-history-routing fully covers [1..6].
	fullStorage := buildStorageRoutingSingleSegShards(t, dir, withBroad, 2)

	hitQ := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contractA, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotHit}
	absentQ := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contractA, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotAbsent}

	t.Run("FullyCoveredStorageRoutingNeverLoadsBroad", func(t *testing.T) {
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

		res, err := mgr.FirstStateDomainChangesContext(ctx, 1, 6, []StateHistoryQuery{hitQ, absentQ})
		if err != nil {
			t.Fatalf("fully covered query failed: %v", err)
		}
		if res[0] == nil || res[0].TxNum != 2 || res[1] != nil {
			t.Fatalf("unexpected result: %+v", res)
		}
		stats := cache.Stats()
		if stats.SystemMisses != 0 || stats.SystemHits != 0 || stats.SystemEntries != 0 {
			t.Fatalf("broad system-routing was eagerly loaded despite full storage-routing coverage: %+v", stats)
		}

		// Corrupt broad routing file on disk; fully covered uncached query must still succeed.
		broadPath := filepath.Join(dir, broadRef.Path)
		orig, err := os.ReadFile(broadPath)
		if err != nil {
			t.Fatal(err)
		}
		bad := bytes.Clone(orig)
		bad[len(bad)-1] ^= 0xFF
		if err := os.WriteFile(broadPath, bad, 0o600); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.WriteFile(broadPath, orig, 0o600) }()

		pinned, err := OpenPinnedManager(dir, fullStorage)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := pinned.FirstStateDomainChangesContext(ctx, 1, 6, []StateHistoryQuery{hitQ, absentQ})
		if err != nil {
			t.Fatalf("uncached fully covered query unexpectedly read corrupt broad routing: %v", err)
		}
		if res2[0] == nil || res2[0].TxNum != 2 || res2[1] != nil {
			t.Fatalf("unexpected uncached result: %+v", res2)
		}
	})

	t.Run("UncoveredTailFallsBackLazilyToBroad", func(t *testing.T) {
		// Strip storage-routing shards covering [5..6] so [1..4] are covered by
		// storage-routing and [5..6] are uncovered (requiring lazy broad fallback).
		partial := cloneManifest(fullStorage)
		kept := partial.Segments[:0]
		for _, ref := range partial.Segments {
			if ref.Kind == SegmentStorageHistoryRouting && ref.FromTxNum > 4 {
				continue
			}
			kept = append(kept, ref)
		}
		partial.Segments = kept
		if err := PublishManifest(dir, partial); err != nil {
			t.Fatal(err)
		}

		// Sub-check 1: hitting in covered [1..4] early-exits BEFORE uncovered [5..6],
		// so broad is STILL never loaded.
		mgrHit, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgrHit.Close()
		cacheHit := mgrHit.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())
		resHit, err := mgrHit.FirstStateDomainChangesContext(ctx, 1, 6, []StateHistoryQuery{hitQ})
		if err != nil || resHit[0] == nil || resHit[0].TxNum != 2 {
			t.Fatalf("partial hitQ = %+v err=%v", resHit, err)
		}
		if stats := cacheHit.Stats(); stats.SystemMisses != 0 {
			t.Fatalf("hit inside covered wave loaded broad unnecessarily: %+v", stats)
		}

		// Sub-check 2: absent key reaches uncovered [5..6], lazily loads broad,
		// and broad proves contractA absent in [5..6] without opening segments 5..6.
		var hiddenPaths []string
		for _, ref := range partial.Segments {
			if (ref.Kind == SegmentHistory || ref.Kind == SegmentAccessor) && ref.FromTxNum >= 5 {
				p := filepath.Join(dir, ref.Path)
				if err := os.Rename(p, p+".hidden"); err != nil {
					t.Fatal(err)
				}
				hiddenPaths = append(hiddenPaths, p)
			}
		}
		defer func() {
			for _, p := range hiddenPaths {
				_ = os.Rename(p+".hidden", p)
			}
		}()

		mgrAbs, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgrAbs.Close()
		cacheAbs := mgrAbs.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())
		resAbs, err := mgrAbs.FirstStateDomainChangesContext(ctx, 1, 6, []StateHistoryQuery{absentQ})
		if err != nil || resAbs[0] != nil {
			t.Fatalf("lazy broad fallback failed on uncovered tail: res=%+v err=%v", resAbs, err)
		}
		if stats := cacheAbs.Stats(); stats.SystemMisses != 1 {
			t.Fatalf("expected 1 lazy broad system-routing load on uncovered tail, got %+v", stats)
		}

		// Sub-check 3: WithHistoryRoutingReadScope preserves request-scoped reuse
		// of the lazily loaded broad routing object on an uncached pinned manager.
		pinnedPartial, err := OpenPinnedManager(dir, partial)
		if err != nil {
			t.Fatal(err)
		}
		scopedCtx := WithHistoryRoutingReadScope(ctx)
		if resScoped, err := pinnedPartial.FirstStateDomainChangesContext(scopedCtx, 1, 6, []StateHistoryQuery{absentQ}); err != nil || resScoped[0] != nil {
			t.Fatalf("first scoped lazy broad query failed: %+v err=%v", resScoped, err)
		}
		broadPath := filepath.Join(dir, broadRef.Path)
		origBroad, err := os.ReadFile(broadPath)
		if err != nil {
			t.Fatal(err)
		}
		badBroad := bytes.Clone(origBroad)
		badBroad[len(badBroad)-1] ^= 0xFF
		if err := os.WriteFile(broadPath, badBroad, 0o600); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.WriteFile(broadPath, origBroad, 0o600) }()
		if resScoped2, err := pinnedPartial.FirstStateDomainChangesContext(scopedCtx, 1, 6, []StateHistoryQuery{absentQ}); err != nil || resScoped2[0] != nil {
			t.Fatalf("same read scope failed to reuse lazy broad image: %+v err=%v", resScoped2, err)
		}
		if _, err := pinnedPartial.FirstStateDomainChangesContext(WithHistoryRoutingReadScope(ctx), 1, 6, []StateHistoryQuery{absentQ}); err == nil {
			t.Fatal("fresh read scope accepted tampered broad routing image")
		}
	})
}

func TestP4AccountRoutingExcludesAuxDomainsWithoutAccountLatest(t *testing.T) {
	const totalTx = 8
	dir := t.TempDir()
	ctx := context.Background()
	owner := coldBuilderOwner(0xF3)

	auxCases := []struct {
		domain kvdomains.KVDomain
		key    []byte
		want   string
	}{
		{kvdomains.AccountFrozenBandwidthAux, []byte{0, 0, 0, 0}, "bw-5"},
		{kvdomains.AccountFrozenV2Aux, []byte{0}, "fv2-5"},
		{kvdomains.AccountUnfrozenV2Aux, []byte{0, 0, 0, 0, 0, 0, 0, 0}, "uv2-5"},
		{kvdomains.AccountVotesAux, []byte{0, 0, 0, 0}, "vote-5"},
		{kvdomains.AccountResourceAux, []byte{0}, "res-5"},
		{kvdomains.AccountPermissionAux, []byte{1}, "perm-5"},
		{kvdomains.AccountFrozenSupplyAux, []byte{0, 0, 0, 0}, "supply-5"},
		{kvdomains.AccountTronPowerAux, []byte{0}, "tp-5"},
	}

	var refs []SegmentRef
	for tx := uint64(1); tx <= totalTx; tx++ {
		filler := coldBuilderOwner(byte(0x20 + tx))
		changes := []*rawdb.StateDomainChange{
			{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      filler,
				PrevExists: true,
				Prev:       []byte{byte(tx)},
			},
		}
		if tx == 5 {
			// Write every Account*Aux domain WITHOUT any StateFlatDomainAccountLatest
			// change for owner (mirroring TVM opUnfreeze/opVoteWitness/Stake-2.0
			// opcodes and direct StateDB mutations).
			for i, tc := range auxCases {
				changes = append(changes, &rawdb.StateDomainChange{
					BlockNum:   tx,
					BlockHash:  common.Hash{byte(tx)},
					TxNum:      tx,
					Seq:        uint64(2 + i),
					FlatDomain: rawdb.StateFlatDomainKVLatest,
					Owner:      owner,
					Generation: 1,
					Domain:     tc.domain,
					Key:        tc.key,
					PrevExists: true,
					Prev:       []byte(tc.want),
				})
			}
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	m := NewManifest(1, totalTx, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	m = buildAccountRoutingShardsWithPolicy(t, dir, m, 2)
	if got := len(accountRoutingShards(manifestLookupView(m))); got != 4 {
		t.Fatalf("account shards = %d, want 4", got)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	for _, tc := range auxCases {
		q := StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 1,
			Domain:     tc.domain,
			Key:        tc.key,
		}
		if accountRoutingQuery(q) {
			t.Fatalf("aux domain %v must not be routed via AccountLatest proxy", tc.domain)
		}
		got, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalTx, []StateHistoryQuery{q})
		if err != nil {
			t.Fatalf("aux domain %v query failed: %v", tc.domain, err)
		}
		if got[0] == nil || got[0].TxNum != 5 || !bytes.Equal(got[0].Prev, []byte(tc.want)) {
			t.Fatalf("aux domain %v got=%+v, want tx=5 %q", tc.domain, got[0], tc.want)
		}
	}
}

func TestP4CacheBudgetAndReadAheadConstants(t *testing.T) {
	if DefaultImmutableAccessorCacheReaders != 2048 {
		t.Fatalf("DefaultImmutableAccessorCacheReaders = %d, want 2048", DefaultImmutableAccessorCacheReaders)
	}
	if DefaultImmutableAccessorCacheBytes != 128<<20 {
		t.Fatalf("DefaultImmutableAccessorCacheBytes = %d, want 128 MiB", DefaultImmutableAccessorCacheBytes)
	}
	if immutableStorageRoutingMaxOpenFiles != 512 {
		t.Fatalf("immutableStorageRoutingMaxOpenFiles = %d, want 512", immutableStorageRoutingMaxOpenFiles)
	}
	if immutableStorageRoutingDirPageMax != 4096 {
		t.Fatalf("immutableStorageRoutingDirPageMax = %d, want 4096", immutableStorageRoutingDirPageMax)
	}
	if storageRoutingSharedMetadataEntries != 512 || storageRoutingSharedMetadataMaxBytes != 128<<20 {
		t.Fatalf("storage shared metadata limits = (%d, %d), want (512, 128 MiB)", storageRoutingSharedMetadataEntries, storageRoutingSharedMetadataMaxBytes)
	}
	if accountRoutingSharedMetadataEntries != 128 {
		t.Fatalf("accountRoutingSharedMetadataEntries = %d, want 128", accountRoutingSharedMetadataEntries)
	}
	if historyReadAheadWindow != 32 || cap(historyReadAheadAdmission) != 32 {
		t.Fatalf("historyReadAheadWindow = %d admission cap = %d, want 32", historyReadAheadWindow, cap(historyReadAheadAdmission))
	}
	c := newImmutableReadCache(t.TempDir(), DefaultImmutableReadCacheConfig())
	defer c.Close()
	if c.storDirPages.cap != immutableStorageRoutingDirPageMax {
		t.Fatalf("storDirPages cap = %d, want %d", c.storDirPages.cap, immutableStorageRoutingDirPageMax)
	}
}

func TestP4StraddlingCompactedSegmentWaveParity(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	contract := coldBuilderOwner(0xF9)
	slotEarly := storageRoutingTestSlot(1)
	slotStraddle := storageRoutingTestSlot(2)
	slotLate := storageRoutingTestSlot(3)

	// Build 12 segments: [1..2], [3..4], [5..6], [7..8], [9..10], [11..12],
	// then build 6 single-segment storage shards so Wave 0 covers shards 0..3 ([1..8])
	// and Wave 1 covers shards 4..5 ([9..12]). Then replace [7..8] and [9..10]
	// with a compacted segment [7..10] that straddles the Wave 0 / Wave 1 boundary!
	var refs []SegmentRef
	for tx := uint64(1); tx <= 12; tx++ {
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(tx, contract, storageRoutingTestSlot(100+tx), fmt.Sprintf("bg-%d", tx)),
		}
		switch tx {
		case 2:
			c := storageRoutingTestChange(tx, contract, slotEarly, "early-2")
			c.Seq = 2
			changes = append(changes, c)
		case 9:
			c := storageRoutingTestChange(tx, contract, slotStraddle, "straddle-9")
			c.Seq = 2
			changes = append(changes, c)
		case 11:
			c := storageRoutingTestChange(tx, contract, slotLate, "late-11")
			c.Seq = 2
			changes = append(changes, c)
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	base := NewManifest(1, 12, refs)
	if err := PublishManifest(dir, base); err != nil {
		t.Fatal(err)
	}
	routed := buildStorageRoutingSingleSegShards(t, dir, base, 2)

	// Build merged segment [7..10] replacing segments 7, 8, 9, 10 while keeping
	// the existing storage routing shards [1..2], [3..4], [5..6], [7..8], [9..10], [11..12].
	straddleChanges := []*rawdb.StateDomainChange{
		storageRoutingTestChange(7, contract, storageRoutingTestSlot(107), "bg-7"),
		storageRoutingTestChange(8, contract, storageRoutingTestSlot(108), "bg-8"),
		storageRoutingTestChange(9, contract, storageRoutingTestSlot(109), "bg-9"),
		func() *rawdb.StateDomainChange {
			c := storageRoutingTestChange(9, contract, slotStraddle, "straddle-9")
			c.Seq = 2
			return c
		}(),
		storageRoutingTestChange(10, contract, storageRoutingTestSlot(110), "bg-10"),
	}
	mergedRefs := writeStorageRoutingTestSegment(t, dir, 7, 10, straddleChanges...)
	straddled := cloneManifest(routed)
	kept := straddled.Segments[:0]
	for _, ref := range straddled.Segments {
		if (ref.Kind == SegmentHistory || ref.Kind == SegmentInverted || ref.Kind == SegmentAccessor) &&
			ref.FromTxNum >= 7 && ref.ToTxNum <= 10 {
			continue
		}
		kept = append(kept, ref)
	}
	straddled.Segments = append(kept, mergedRefs...)
	if err := PublishManifest(dir, straddled); err != nil {
		t.Fatal(err)
	}

	oracleManifest := cloneManifest(straddled)
	oracleSegs := oracleManifest.Segments[:0]
	for _, ref := range oracleManifest.Segments {
		if ref.Kind == SegmentStorageHistoryRouting {
			continue
		}
		oracleSegs = append(oracleSegs, ref)
	}
	oracleManifest.Segments = oracleSegs

	oracle, err := OpenPinnedManager(dir, oracleManifest)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	qs := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotEarly},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotStraddle},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: slotLate},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contract, Generation: 1, Domain: kvdomains.ContractStorage, Key: storageRoutingTestSlot(999)},
	}
	for from := uint64(1); from <= 12; from++ {
		want, err := oracle.FirstStateDomainChangesContext(ctx, from, 12, qs)
		if err != nil {
			t.Fatalf("oracle from=%d: %v", from, err)
		}
		got, err := mgr.FirstStateDomainChangesContext(ctx, from, 12, qs)
		if err != nil {
			t.Fatalf("routed from=%d: %v", from, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("straddling wave parity mismatch at from=%d:\ngot  %+v\nwant %+v", from, got, want)
		}
	}
}
