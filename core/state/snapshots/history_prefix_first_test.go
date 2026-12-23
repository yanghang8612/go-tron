package snapshots

import (
	"bytes"
	"context"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestFindFirstStateDomainChangesByPrefixAndDomainsLazyV13(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change dataset config")
	}

	var owner, other common.Address
	owner[0], owner[20] = 0x41, 0x11
	other[0], other[20] = 0x41, 0x22

	buildV13Seg := func(fromTx, toTx uint64, changes []*rawdb.StateDomainChange) []SegmentRef {
		bh := common.Hash{byte(fromTx)}
		for _, ch := range changes {
			ch.BlockHash = bh
		}
		txRanges := []*rawdb.StateTxRange{{
			BlockNum:   fromTx,
			BlockHash:  bh,
			BeginTxNum: fromTx,
			EndTxNum:   toTx,
		}}
		baseRef := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        fromTx,
			ToTxNum:          toTx,
			AggregationSteps: 1,
			Path:             cfg.HistoryPath(fromTx, toTx),
		}
		segRef, accRef, err := writeHistoryKeyClusteredFiles(dir, baseRef, changes, txRanges)
		if err != nil {
			t.Fatalf("writeHistoryKeyClusteredFiles(%d..%d): %v", fromTx, toTx, err)
		}
		return []SegmentRef{segRef, accRef}
	}

	// Segment 1 [1..10]: vote/a at tx 3 and tx 7, storage slot at tx 4.
	seg1 := buildV13Seg(1, 10, []*rawdb.StateDomainChange{
		{BlockNum: 1, TxNum: 3, Seq: 0, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.AccountVotesAux, Key: []byte("vote/a"), PrevExists: true, Prev: []byte("v3")},
		{BlockNum: 1, TxNum: 4, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.ContractStorage, Key: []byte("slot/1"), PrevExists: true, Prev: []byte("s4")},
		{BlockNum: 1, TxNum: 7, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.AccountVotesAux, Key: []byte("vote/a"), PrevExists: true, Prev: []byte("v7")},
	})
	// Segment 2 [11..20]: vote/a again at tx 12 (should be skipped without opening seg2!),
	// plus unrelated owner at tx 15.
	seg2 := buildV13Seg(11, 20, []*rawdb.StateDomainChange{
		{BlockNum: 11, TxNum: 12, Seq: 0, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.AccountVotesAux, Key: []byte("vote/a"), PrevExists: true, Prev: []byte("v12")},
		{BlockNum: 11, TxNum: 15, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: other, Generation: 0, Domain: kvdomains.AccountVotesAux, Key: []byte("vote/other"), PrevExists: true, Prev: []byte("o15")},
	})
	// Segment 3 [21..30]: vote/a at tx 22 (skipped), unf/x at tx 25 (first time!),
	// and unf/x again at tx 28 (should stop after tx 25).
	seg3 := buildV13Seg(21, 30, []*rawdb.StateDomainChange{
		{BlockNum: 21, TxNum: 22, Seq: 0, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.AccountVotesAux, Key: []byte("vote/a"), PrevExists: true, Prev: []byte("v22")},
		{BlockNum: 21, TxNum: 25, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.AccountUnfrozenV2Aux, Key: []byte("unf/x"), PrevExists: false},
		{BlockNum: 21, TxNum: 28, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.AccountUnfrozenV2Aux, Key: []byte("unf/x"), PrevExists: true, Prev: []byte("u28")},
	})

	refs := append(append(append([]SegmentRef(nil), seg1...), seg2...), seg3...)
	if err := PublishManifest(dir, NewManifest(1, 30, refs)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())
	defer cache.Close()

	// 1. Multi-domain FindFirst across AccountVotesAux + AccountUnfrozenV2Aux:
	//    must use 0x02 high-byte prefix (ignoring ContractStorage 0x0100),
	//    pick vote/a@tx3, unf/x@tx25, and NEVER open seg2's .seg file!
	gotDomains, err := mgr.FindFirstStateDomainChangesByDomains(ctx, 1, 30, owner, 0, []kvdomains.KVDomain{
		kvdomains.AccountVotesAux,
		kvdomains.AccountUnfrozenV2Aux,
	})
	if err != nil {
		t.Fatalf("FindFirstStateDomainChangesByDomains: %v", err)
	}
	if len(gotDomains) != 2 {
		t.Fatalf("got %d domains, want 2: %+v", len(gotDomains), gotDomains)
	}
	if ch := gotDomains[kvdomains.AccountVotesAux]["vote/a"]; ch == nil || ch.TxNum != 3 || !bytes.Equal(ch.Prev, []byte("v3")) {
		t.Fatalf("vote/a = %+v, want tx=3 prev=v3", ch)
	}
	if ch := gotDomains[kvdomains.AccountUnfrozenV2Aux]["unf/x"]; ch == nil || ch.TxNum != 25 || ch.PrevExists {
		t.Fatalf("unf/x = %+v, want tx=25 prevExists=false", ch)
	}
	// seg1 and seg3 needed .seg opens (2 misses); seg2 MUST NOT have opened .seg!
	if misses := cache.statsSegMisses.Load(); misses != 2 {
		t.Fatalf("segment cache misses = %d, want 2 (seg2 .seg must remain lazily unopened)", misses)
	}

	// 2. Second identical query must get 100% cache hits (0 additional misses).
	_, err = mgr.FindFirstStateDomainChangesByDomains(ctx, 1, 30, owner, 0, []kvdomains.KVDomain{
		kvdomains.AccountVotesAux,
		kvdomains.AccountUnfrozenV2Aux,
	})
	if err != nil {
		t.Fatalf("second FindFirstStateDomainChangesByDomains: %v", err)
	}
	if misses := cache.statsSegMisses.Load(); misses != 2 {
		t.Fatalf("segment cache misses after warm call = %d, want 2", misses)
	}
	if kvHits := cache.statsKVHits.Load(); kvHits < 3 {
		t.Fatalf("accessor cache hits = %d, want >= 3", kvHits)
	}

	// 3. Single-domain prefix query starting at tx=5 must pick vote/a@tx7 (not tx3 or tx12).
	gotPrefix, err := mgr.FindFirstStateDomainChangesByPrefix(ctx, 5, 30, owner, 0, kvdomains.AccountVotesAux, []byte("vote/"))
	if err != nil {
		t.Fatalf("FindFirstStateDomainChangesByPrefix: %v", err)
	}
	if ch := gotPrefix["vote/a"]; ch == nil || ch.TxNum != 7 || !bytes.Equal(ch.Prev, []byte("v7")) {
		t.Fatalf("prefix vote/a from tx 5 = %+v, want tx=7 prev=v7", ch)
	}
}

func TestCoveredStateDomainChangeTxRangeContiguousAndGapped(t *testing.T) {
	dir := t.TempDir()
	refs := []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 10, Path: "history/state-domain-change-1-10.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 10, Path: "history/state-domain-change-1-10.kv", SelfIndexed: true},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 11, ToTxNum: 20, Path: "history/state-domain-change-11-20.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 11, ToTxNum: 20, Path: "history/state-domain-change-11-20.kv", SelfIndexed: true},
		// Gap [21..24]
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 25, ToTxNum: 40, Path: "history/state-domain-change-25-40.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 25, ToTxNum: 40, Path: "history/state-domain-change-25-40.kv", SelfIndexed: true},
	}
	if err := PublishManifest(dir, NewManifest(1, 40, refs)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}

	// Contiguous [5..20], stops before gap [21..24].
	cov, ok, err := mgr.CoveredStateDomainChangeTxRange(5, 35)
	if err != nil || !ok || cov != 20 {
		t.Fatalf("Covered(5, 35) = (%d, %v, %v), want (20, true, nil)", cov, ok, err)
	}
	// Capped at toTxNum when fully covered.
	cov, ok, err = mgr.CoveredStateDomainChangeTxRange(5, 18)
	if err != nil || !ok || cov != 18 {
		t.Fatalf("Covered(5, 18) = (%d, %v, %v), want (18, true, nil)", cov, ok, err)
	}
	// Starts inside gap -> ok=false.
	cov, ok, err = mgr.CoveredStateDomainChangeTxRange(22, 40)
	if err != nil || ok || cov != 0 {
		t.Fatalf("Covered(22, 40) = (%d, %v, %v), want (0, false, nil)", cov, ok, err)
	}
	// Starts inside third segment -> fully covered through 40.
	cov, ok, err = mgr.CoveredStateDomainChangeTxRange(25, 50)
	if err != nil || !ok || cov != 40 {
		t.Fatalf("Covered(25, 50) = (%d, %v, %v), want (40, true, nil)", cov, ok, err)
	}
}
