package snapshots

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestSelectBudgetedCoarseHistoryCompactionAvoidsOversizedRescanAndBisects(t *testing.T) {
	// Build 2,048 contiguous step=1 candidates of 40 MiB each.
	// With MaxSteps=1024 and MaxSources=64:
	//   Case 1 (MaxInputBytes = 4 GiB): selects exact 64-source power-of-two
	//   prefix in <= 64 readCost calls (NOT scanning all 2,048 candidates!).
	//   Case 2 (MaxInputBytes = 2 GiB): 64 * 40 MiB = 2.56 GiB exceeds 2 GiB,
	//   so bisection picks exact 32-source power-of-two prefix (1.28 GiB) with
	//   zero disk reads on the rejected 64-source span (manifest byte fail-fast!).
	const total = 2048
	const perSegBytes = uint64(40 << 20)
	candidates := make([]historyCompactionCandidate, total)
	for i := 0; i < total; i++ {
		tx := uint64(i + 1)
		candidates[i] = historyCompactionCandidate{
			history: SegmentRef{
				Dataset:          SegmentDatasetStateDomainChange,
				Kind:             SegmentHistory,
				FromTxNum:        tx,
				ToTxNum:          tx,
				AggregationSteps: 1,
				Size:             perSegBytes,
				Path:             fmt.Sprintf("history/state-domain-change-%d-%d.seg", tx, tx),
			},
		}
	}

	var calls int
	readCost := func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
		calls++
		return historyCompactionInputCost{
			bytes:   c.history.Size,
			records: 1000,
		}, nil
	}

	sel64, ok, err := selectBudgetedCoarseHistoryCompactionRun(
		context.Background(),
		candidates,
		2,
		1024,
		CompactionConfig{
			MaxInputBytes:   4 << 30,
			MaxInputRecords: 128_000_000,
			MaxSources:      64,
		},
		readCost,
	)
	if err != nil || !ok {
		t.Fatalf("case 1: ok=%v err=%v", ok, err)
	}
	if len(sel64.candidates) != 64 || sel64.aggregationSteps != 64 || sel64.fromTxNum != 1 || sel64.toTxNum != 64 {
		t.Fatalf("case 1: got len=%d steps=%d [%d..%d], want 64 [1..64]", len(sel64.candidates), sel64.aggregationSteps, sel64.fromTxNum, sel64.toTxNum)
	}
	if calls > 64 {
		t.Fatalf("case 1: readCost calls=%d, want <= 64 (regression to O(N) rescan!)", calls)
	}

	calls = 0
	sel32, ok, err := selectBudgetedCoarseHistoryCompactionRun(
		context.Background(),
		candidates,
		2,
		1024,
		CompactionConfig{
			MaxInputBytes:   2 << 30,
			MaxInputRecords: 128_000_000,
			MaxSources:      64,
		},
		readCost,
	)
	if err != nil || !ok {
		t.Fatalf("case 2: ok=%v err=%v", ok, err)
	}
	if len(sel32.candidates) != 32 || sel32.aggregationSteps != 32 || sel32.fromTxNum != 1 || sel32.toTxNum != 32 {
		t.Fatalf("case 2: got len=%d steps=%d [%d..%d], want 32 [1..32]", len(sel32.candidates), sel32.aggregationSteps, sel32.fromTxNum, sel32.toTxNum)
	}
	if calls > 32 {
		t.Fatalf("case 2: readCost calls=%d, want <= 32 (manifest byte fail-fast should skip 64-source reads)", calls)
	}
}

func TestMetadataHistoryRoutingCoalescesFragmentedPagesAndDropsStaleRows(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	owner := coldBuilderOwner(0xCC)

	var refs []SegmentRef
	for tx := uint64(1); tx <= 12; tx++ {
		var changes []*rawdb.StateDomainChange
		if tx == 7 {
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractMetadata,
				Key:        []byte("abi-v7"),
				PrevExists: true,
				Prev:       []byte("meta-7"),
			})
		} else {
			changes = append(changes, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("acct-%d", tx)))
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	if err := PublishManifest(dir, NewManifest(1, 12, refs)); err != nil {
		t.Fatal(err)
	}

	// Build 12 separate 1-row fragmented metadata-routing pages (simulating mainnet's 33k tiny pages).
	for tx := uint64(1); tx <= 12; tx++ {
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		next := tx
		pageRef, built, err := buildMetadataHistoryRoutingWithOptions(ctx, dir, m, 1, tx, &next, smallSystemRoutingWorkLimit{bytes: 128 << 20, duration: 2 * time.Second}, 0)
		if err != nil || !built || pageRef.Rows != 1 {
			t.Fatalf("build 1-row page tx=%d: ref=%+v built=%v err=%v", tx, pageRef, built, err)
		}
		if _, err := NewAggregator(dir).Integrate(1, 12, []SegmentRef{pageRef}); err != nil {
			t.Fatalf("integrate tx=%d: %v", tx, err)
		}
	}

	mBefore, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	beforeIndices, _ := manifestMetadataRoutingRows(manifestLookupView(mBefore))
	if got := len(beforeIndices); got != 12 {
		t.Fatalf("fragmented metadata pages = %d, want 12", got)
	}
	if !hasPotentialIdleHistoryRouting(mBefore, time.Now(), time.Now().Add(time.Hour)) {
		t.Fatal("expected hasPotentialIdleHistoryRouting to detect fragmented metadata pages")
	}

	// Compact history [1..2] first to create stale rows inside fragmented pages 1 & 2.
	if comp, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, CompactionConfig{MaxSteps: 2, DeleteObsolete: false}); err != nil || !comp.Merged {
		t.Fatalf("compact [1..2]: %+v err=%v", comp, err)
	}

	// One idle refreshMetadataHistoryRoutingContext call must coalesce all 12 tiny pages
	// into 1 shard, dropping stale rows for compacted [1..2] and retaining active [3..12] (10 rows).
	built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false)
	if err != nil || !built {
		t.Fatalf("coalesce refresh: built=%v err=%v", built, err)
	}

	mAfter, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	afterIndices, _ := manifestMetadataRoutingRows(manifestLookupView(mAfter))
	if len(afterIndices) != 1 {
		t.Fatalf("coalesced metadata pages = %d, want 1", len(afterIndices))
	}
	shard := mAfter.Segments[afterIndices[0]]
	if shard.FromTxNum != 1 || shard.ToTxNum != 12 || shard.Rows != 10 {
		t.Fatalf("coalesced shard = %+v, want [1..12] rows=10", shard)
	}
	if err := CheckMetadataHistoryRouting(dir, shard); err != nil {
		t.Fatalf("CheckMetadataHistoryRouting: %v", err)
	}

	// Authoritative query via Manager + ImmutableReadCache + metadataShardScanCursor.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())
	qHit := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("abi-v7")}
	qMiss := StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("missing")}
	got, err := mgr.FirstStateDomainChangesContext(ctx, 1, 12, []StateHistoryQuery{qHit, qMiss})
	if err != nil {
		t.Fatalf("FirstStateDomainChangesContext: %v", err)
	}
	if got[0] == nil || got[0].TxNum != 7 || string(got[0].Prev) != "meta-7" {
		t.Fatalf("qHit got %+v, want tx=7 meta-7", got[0])
	}
	if got[1] != nil {
		t.Fatalf("qMiss got %+v, want nil", got[1])
	}
}

func TestEventLogCompactionDeferredRetiredTrimPiggybacksSinglePublish(t *testing.T) {
	dir := t.TempDir()
	cache := NewChainFreezerVerificationCache(dir)
	addr := common.BytesToAddress(eventLogTestAddress(0x81))
	topic := common.Hash{0xbb}

	var refs []SegmentRef
	for seg := uint64(0); seg < 4; seg++ {
		from := seg*10 + 1
		to := from + 9
		var rows []EventLog
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*10)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			rows = append(rows, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic[:]},
					Data:    []byte("ev"),
				},
			})
		}
		evRef, idxRef := buildV4TestPairForCompactor(t, dir, from, to, common.Hash{byte(0x20 + seg)}, rows)
		refs = append(refs, evRef, idxRef)
		if err := cache.recordTrustedEventLogs(dir, idxRef, []SegmentRef{evRef}); err != nil {
			t.Fatal(err)
		}
	}
	initM, err := NewAggregator(dir).Integrate(1, 40, refs)
	if err != nil {
		t.Fatal(err)
	}

	// Pass 1: DeferRetiredTrim=true must publish ONCE (gen + 1), delete 4 files, and return UnlinkedPaths.
	res1, err := CompactEventLogs(dir, EventLogCompactionConfig{
		TargetBlocks:      20,
		MaxSourceSegments: 2,
		VerificationCache: cache,
		DeferRetiredTrim:  true,
	})
	if err != nil || !res1.Compacted {
		t.Fatalf("pass 1: %+v err=%v", res1, err)
	}
	if res1.Generation != initM.Generation+1 || res1.DeletedFiles != 4 || res1.RetiredTrimmed != 0 || len(res1.UnlinkedPaths) != 4 {
		t.Fatalf("pass 1 unexpected single-publish state: %+v initGen=%d", res1, initM.Generation)
	}

	// Pass 2: piggybacking PendingRetiredTrimRefs trims pass 1's 4 retired entries in ONE publish (gen + 2).
	res2, err := CompactEventLogs(dir, EventLogCompactionConfig{
		TargetBlocks:           20,
		MaxSourceSegments:      2,
		VerificationCache:      cache,
		DeferRetiredTrim:       true,
		PendingRetiredTrim:     res1.UnlinkedPaths,
		PendingRetiredTrimRefs: res1.UnlinkedRefs,
	})
	if err != nil || !res2.Compacted {
		t.Fatalf("pass 2: %+v err=%v", res2, err)
	}
	if res2.Generation != initM.Generation+2 || res2.RetiredTrimmed != 4 || len(res2.UnlinkedPaths) != 4 {
		t.Fatalf("pass 2 unexpected piggyback trim state: %+v initGen=%d", res2, initM.Generation)
	}
}
