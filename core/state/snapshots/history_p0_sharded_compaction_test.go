package snapshots

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func multiShardAccountFixture(t *testing.T, segs int, accounts int) (string, *Manifest, []StateHistoryQuery) {
	t.Helper()
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	var queries []StateHistoryQuery
	for i := 0; i < accounts; i++ {
		var id common.AccountID
		binary.BigEndian.PutUint64(id[12:], uint64(i+100))
		queries = append(queries, StateHistoryQuery{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      id.Address(common.AddressPrefixMainnet),
		})
	}
	var refs []SegmentRef
	for tx := uint64(1); tx <= uint64(segs); tx++ {
		if err := rawdb.WriteStateTxRange(db, tx, common.Hash{byte(tx)}, tx, tx); err != nil {
			t.Fatal(err)
		}
		for i, q := range queries {
			// Spread account changes across different shards and leave some
			// accounts completely absent to exercise both positive and negative skips.
			if i%5 == 4 {
				continue
			}
			if (uint64(i)+tx)%3 != 0 && !(tx == 1 && i == 0) {
				continue
			}
			row := &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        uint64(i),
				FlatDomain: q.FlatDomain,
				Owner:      q.Owner,
				PrevExists: true,
				Prev:       []byte{byte(i), byte(tx)},
			}
			if err := rawdb.WriteStateDomainChange(db, row); err != nil {
				t.Fatal(err)
			}
		}
		built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, fmt.Sprintf("history/state-domain-change-p0-shard-%d.seg", tx))
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, built...)
	}
	m := NewManifest(1, uint64(segs), refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	return dir, m, queries
}

func TestAccountHistoryRoutingMultiShardBuildQueryAndScopedRetirement(t *testing.T) {
	ctx := context.Background()
	dir, m, queries := multiShardAccountFixture(t, 6, 15)
	oracle, err := OpenPinnedManager(dir, m)
	if err != nil {
		t.Fatal(err)
	}

	policy := accountRoutingShardPolicy{
		maxSources:  2,
		targetRows:  accountRoutingShardTargetRows,
		targetBytes: accountRoutingShardTargetBytes,
	}
	budget := accountRoutingDictionaryBudget{remaining: accountRoutingNewDictionaryKeys}

	var firstShardRef SegmentRef
	for pass := 0; pass < 3; pass++ {
		ref, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 2, budget, policy, true)
		if err != nil || !built {
			t.Fatalf("pass %d build sharded account routing: built=%t err=%v", pass, built, err)
		}
		if pass == 0 {
			firstShardRef = ref
		}
		m, err = NewAggregator(dir).Integrate(m.VisibleTxStart, m.VisibleTxEnd, []SegmentRef{ref})
		if err != nil {
			t.Fatalf("pass %d integrate: %v", pass, err)
		}
	}

	// Fourth pass should be a no-op since all 6 sources are covered across 3 shards.
	if _, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 2, budget, policy, true); err != nil || built {
		t.Fatalf("expected no-op after full sharded coverage, got built=%t err=%v", built, err)
	}

	shards := accountRoutingShards(m)
	if len(shards) != 3 {
		t.Fatalf("expected 3 non-overlapping account routing shards, got %d: %+v", len(shards), shards)
	}
	if shards[0] != firstShardRef {
		t.Fatalf("sealed shard 0 was unexpectedly replaced: got %+v want %+v", shards[0], firstShardRef)
	}
	if shards[0].FromTxNum != 1 || shards[0].ToTxNum != 2 ||
		shards[1].FromTxNum != 3 || shards[1].ToTxNum != 4 ||
		shards[2].FromTxNum != 5 || shards[2].ToTxNum != 6 {
		t.Fatalf("unexpected shard ranges: %+v", shards)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("multi-shard manifest Validate failed: %v", err)
	}
	if err := m.ValidateProduction(); err != nil {
		t.Fatalf("multi-shard manifest validation failed: %v", err)
	}
	// Overlapping account routing shards must still be rejected by Validate.
	bad := cloneManifest(m)
	overlap := shards[1]
	overlap.Path = "history/account-routing-overlap.route"
	overlap.FromTxNum = 2
	bad.Segments = append(bad.Segments, overlap)
	if err := bad.Validate(); err == nil {
		t.Fatalf("overlapping account routing shards accepted by Validate")
	}

	for _, shard := range shards {
		if err := checkAccountHistoryRoutingContext(ctx, dir, m, shard); err != nil {
			t.Fatalf("strict check shard [%d,%d]: %v", shard.FromTxNum, shard.ToTxNum, err)
		}
	}

	// Query both via default uncached OpenPinnedManager and via Manager with
	// ImmutableReadCache across all sub-ranges.
	pinnedUncached, err := OpenPinnedManager(dir, m)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Close() }()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	for from := uint64(1); from <= 6; from++ {
		for to := from; to <= 6; to++ {
			want, err := oracle.FirstStateDomainChangesContext(ctx, from, to, queries)
			if err != nil {
				t.Fatalf("oracle [%d,%d]: %v", from, to, err)
			}
			gotUncached, err := pinnedUncached.FirstStateDomainChangesContext(ctx, from, to, queries)
			if err != nil {
				t.Fatalf("uncached sharded [%d,%d]: %v", from, to, err)
			}
			if !reflect.DeepEqual(gotUncached, want) {
				t.Fatalf("uncached sharded mismatch on [%d,%d]", from, to)
			}
			pinned, rel, err := mgr.PinHistoryReadView()
			if err != nil {
				t.Fatalf("pin [%d,%d]: %v", from, to, err)
			}
			gotCached, err := pinned.FirstStateDomainChangesContext(ctx, from, to, queries)
			rel()
			if err != nil {
				t.Fatalf("cached sharded [%d,%d]: %v", from, to, err)
			}
			if !reflect.DeepEqual(gotCached, want) {
				t.Fatalf("cached sharded mismatch on [%d,%d]", from, to)
			}
		}
	}
	if stats := cache.Stats(); stats.AccountOpenFDs != 3 || stats.AccountHits == 0 || stats.AccountPageHits == 0 {
		t.Fatalf("expected all 3 shards open and hitting shared page cache, got %+v", stats)
	}

	// Compact [3, 4] inside shard 1 and verify rebuilding refreshes ONLY shard 1
	// without touching sealed shard 0 or shard 2.
	compactRes, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MinSteps: 2,
		MaxSteps: 2,
	})
	if err != nil || !compactRes.Merged {
		t.Fatalf("compact [1,2]: merged=%t err=%v", compactRes.Merged, err)
	}
	m, err = LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Compacting [1,2] made shard 0 uncovered inside [1,2]; rebuilding with
	// allowSealedRewrite=true must replace ONLY shard 0 and keep shards 1 & 2.
	rebuiltRef, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 2, budget, policy, true)
	if err != nil || !built {
		t.Fatalf("rebuild interior compacted shard: built=%t err=%v", built, err)
	}
	m2, err := NewAggregator(dir).Integrate(m.VisibleTxStart, m.VisibleTxEnd, []SegmentRef{rebuiltRef})
	if err != nil {
		t.Fatal(err)
	}
	shards2 := accountRoutingShards(m2)
	if len(shards2) != 3 || shards2[1] != shards[1] || shards2[2] != shards[2] || shards2[0].Path == shards[0].Path {
		t.Fatalf("interior shard rebuild disturbed siblings: before=%+v after=%+v", shards, shards2)
	}

	// Verify VerifyActiveHistoryRoutingForRetiredContext scopes strictly to
	// overlapping active shards: corrupting unrelated shard 2 on disk must not
	// break retirement verification of old shard 0 ([1,2]).
	shard2Path := filepath.Join(dir, shards2[2].Path)
	origShard2, err := os.ReadFile(shard2Path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(shard2Path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.WriteFile(shard2Path, origShard2, 0600) }()
	if err := VerifyActiveHistoryRoutingForRetiredContext(ctx, dir, m2, []SegmentRef{shards[0]}); err != nil {
		t.Fatalf("scoped account-routing retired verify unexpectedly checked unrelated shard 2: %v", err)
	}
	if err := VerifyActiveHistoryRoutingForRetiredContext(ctx, dir, m2, []SegmentRef{shards[2]}); err == nil {
		t.Fatalf("scoped account-routing retired verify missed corrupt overlapping shard 2")
	}
}

func TestIrregularStepCompactionFallbackAndCoarseBudget(t *testing.T) {
	makeCandidates := func(steps ...uint64) []historyCompactionCandidate {
		out := make([]historyCompactionCandidate, len(steps))
		var tx uint64 = 1
		for i, st := range steps {
			out[i] = historyCompactionCandidate{
				history: SegmentRef{
					Dataset:          SegmentDatasetStateDomainChange,
					Kind:             SegmentHistory,
					FromTxNum:        tx,
					ToTxNum:          tx + st - 1,
					AggregationSteps: st,
					Path:             fmt.Sprintf("history/seg-%d.seg", i),
				},
			}
			tx += st
		}
		return out
	}

	// Irregular steps emitted by BusyLeafOnly must NOT be stranded forever.
	sel, ok := selectHistoryCompactionCandidatesRunAtLeast(makeCandidates(3, 3, 3, 3), 2, 1024)
	if !ok || len(sel.candidates) != 4 || sel.aggregationSteps != 12 {
		t.Fatalf("irregular [3,3,3,3] stranded: ok=%t sel=%+v", ok, sel)
	}
	sel, ok = selectHistoryCompactionCandidatesRunAtLeast(makeCandidates(5, 7, 3, 6), 2, 1024)
	if !ok || len(sel.candidates) != 4 || sel.aggregationSteps != 21 {
		t.Fatalf("irregular [5,7,3,6] stranded: ok=%t sel=%+v", ok, sel)
	}

	// Pure power-of-two catalogs must preserve strict Erigon alignment without
	// prematurely merging non-aligned suffixes like [4, 2, 1].
	if sel, ok := selectHistoryCompactionCandidatesRunAtLeast(makeCandidates(4, 2, 1), 2, 4); ok {
		t.Fatalf("pure power-of-two [4,2,1] unexpectedly triggered irregular merge: %+v", sel)
	}

	// Budgeted coarse compaction must advance past an oversized leading pair
	// instead of deadlocking trailing small segments.
	cands := makeCandidates(256, 256, 1, 1, 1, 1)
	oversizedBytes := idleHistoryCompactionMaxInputBytes/2 + (256 << 20)
	costs := map[string]historyCompactionInputCost{
		"history/seg-0.seg": {bytes: oversizedBytes, logicalBytes: oversizedBytes * 2, records: 80_000_000},
		"history/seg-1.seg": {bytes: oversizedBytes, logicalBytes: oversizedBytes * 2, records: 80_000_000},
		"history/seg-2.seg": {bytes: 20 << 20, logicalBytes: 60 << 20, records: 500_000},
		"history/seg-3.seg": {bytes: 20 << 20, logicalBytes: 60 << 20, records: 500_000},
		"history/seg-4.seg": {bytes: 20 << 20, logicalBytes: 60 << 20, records: 500_000},
		"history/seg-5.seg": {bytes: 20 << 20, logicalBytes: 60 << 20, records: 500_000},
	}
	cfg := CompactionConfig{
		MaxSteps:        1024,
		MaxInputBytes:   idleHistoryCompactionMaxInputBytes,
		MaxInputRecords: idleHistoryCompactionMaxInputRecords,
		MaxSources:      idleHistoryCompactionMaxSources,
	}
	sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, 1024, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
		return costs[c.history.Path], nil
	})
	if err != nil || !ok {
		t.Fatalf("budgeted coarse selection failed: ok=%t err=%v", ok, err)
	}
	if sel.candidates[0].history.Path != "history/seg-2.seg" || len(sel.candidates) != 4 || sel.aggregationSteps != 4 {
		t.Fatalf("expected skip past oversized [seg-0,seg-1] to [seg-2..seg-5], got %+v", sel)
	}
}

func TestHeavyAccountRoutingFairShareAdvancesAlongsideLightRouting(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	var refs []SegmentRef
	for tx := uint64(1); tx <= 130; tx++ {
		refs = append(refs, buildRoutingBudgetBenchmarkHistory(t, dir, tx, tx, 1)...)
	}
	m := NewManifest(1, 130, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	// Prime broad system routing so heavy-routing turns focus on account-history-routing.
	for i := 0; i < 4; i++ {
		built, err := refreshSystemHistoryRoutingWithStateContext(ctx, dir, false, nil, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if !built {
			break
		}
	}

	runner := NewRunner(&priorityCompactionTestChain{idle: false}, Config{
		Dir:                dir,
		Enabled:            true,
		HistoryDataset:     SegmentDatasetStateDomainChange,
		HistoryCatchupMode: HistoryCatchupThroughput,
		CompactMaxSteps:    defaultCompactionMaxSteps,
		HeavyWorkGate:      maintenance.NewHeavyWorkGate(),
		MetricsNamespace:   "test/" + strings.ReplaceAll(t.Name(), "/", "_") + "/",
	})
	t.Cleanup(runner.cancel)

	accountBuilt := false
	merged := false
	for turn := 0; turn < 10; turn++ {
		runner.compactionBudget.notBefore = time.Time{}
		runner.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
		res, err := runner.compactHistory(ctx, true)
		if err != nil {
			t.Fatalf("turn %d: %v", turn, err)
		}
		if res.Merged {
			merged = true
		}
		cur, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(accountRoutingShards(cur)) > 0 {
			accountBuilt = true
		}
		if accountBuilt && merged {
			break
		}
	}
	if !accountBuilt || !merged {
		t.Fatalf("expected both sharded account routing and history compaction to advance under busy light-routing load: accountBuilt=%t merged=%t", accountBuilt, merged)
	}
}
