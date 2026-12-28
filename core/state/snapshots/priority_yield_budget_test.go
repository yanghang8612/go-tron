package snapshots

import (
	"context"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestForegroundYieldContextTracksWaitAndNilFastPath(t *testing.T) {
	// Nil fence fast path must be zero-alloc and non-blocking.
	bgCtx, bgWaited := WithForegroundYield(context.Background(), nil)
	if foregroundShouldYield(bgCtx) {
		t.Fatal("expected nil fence to never request yield")
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := yieldForForegroundContext(bgCtx); err != nil {
			t.Fatalf("yieldForForegroundContext(nil): %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("yieldForForegroundContext(nil) allocated %.2f times/op, want 0", allocs)
	}
	if bgWaited() != 0 {
		t.Fatalf("expected 0 waited duration for nil fence, got %v", bgWaited())
	}

	// Active foreground hold causes cooperative yield and tracks waited duration.
	fence := maintenance.NewBlockInsertPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
	exitFG := fence.EnterForegroundBlockInsert()
	yieldCtx, waited := WithForegroundYield(context.Background(), fence)
	if !foregroundShouldYield(yieldCtx) {
		exitFG()
		t.Fatal("expected foregroundShouldYield=true during active foreground hold")
	}
	go func() {
		time.Sleep(15 * time.Millisecond)
		exitFG()
	}()
	start := time.Now()
	if err := yieldForForegroundContext(yieldCtx); err != nil {
		t.Fatalf("yieldForForegroundContext: %v", err)
	}
	elapsed := time.Since(start)
	w := waited()
	if w < 10*time.Millisecond {
		t.Fatalf("expected waited >= 10ms, got %v (elapsed=%v)", w, elapsed)
	}
	if net := subtractYieldWait(elapsed, w); net > elapsed {
		t.Fatalf("subtractYieldWait(%v, %v) = %v", elapsed, w, net)
	}
	if got := subtractYieldWait(5*time.Millisecond, 10*time.Millisecond); got != 0 {
		t.Fatalf("subtractYieldWait underflow = %v, want 0", got)
	}
}

func TestCallTraceReaderCacheBudgetLazyBlockTxTableAndRoutingPriority(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	addr := common.AccountID{0x11, 0x22, 0x33}
	for blk := uint64(0); blk < 8; blk++ {
		rec := &rawdb.CallTraceBlockRecord{
			BlockNum: blk,
			Entries: []rawdb.CallTraceBlockEntry{
				{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom | rawdb.CallTraceRoleTo},
			},
		}
		if err := rawdb.WriteCallTraceBlock(db, rec); err != nil {
			t.Fatalf("WriteCallTraceBlock(%d): %v", blk, err)
		}
	}
	beginTx := func(blk uint64) (uint64, error) { return blk * 2, nil }
	blockHash := func(blk uint64) (common.Hash, error) {
		var h common.Hash
		h[31] = byte(blk + 1)
		return h, nil
	}

	segRef1, err := BuildCallTraceSegmentFromRawDB(context.Background(), db, dir, 0, 3, beginTx, blockHash)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRawDB(1): %v", err)
	}
	segRef2, err := BuildCallTraceSegmentFromRawDB(context.Background(), db, dir, 4, 7, beginTx, blockHash)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRawDB(2): %v", err)
	}
	routingRef, err := BuildCallTraceRoutingShard(context.Background(), dir, []SegmentRef{segRef1, segRef2})
	if err != nil {
		t.Fatalf("BuildCallTraceRoutingShard: %v", err)
	}

	// Open once to measure exact initial charge.
	probeSeg, err := OpenCallTraceSegment(dir, segRef1)
	if err != nil {
		t.Fatalf("OpenCallTraceSegment: %v", err)
	}
	segChargeBefore := probeSeg.CachedBytes()
	if _, err := probeSeg.ensureBlockTxTable(); err != nil {
		_ = probeSeg.Close()
		t.Fatalf("ensureBlockTxTable: %v", err)
	}
	segChargeAfter := probeSeg.CachedBytes()
	_ = probeSeg.Close()
	if segChargeAfter <= segChargeBefore {
		t.Fatalf("expected CachedBytes to grow after ensureBlockTxTable: before=%d after=%d", segChargeBefore, segChargeAfter)
	}
	probeRouting, err := OpenCallTraceRouting(dir, routingRef)
	if err != nil {
		t.Fatalf("OpenCallTraceRouting: %v", err)
	}
	routingCharge := probeRouting.CachedBytes()
	_ = probeRouting.Close()

	// Budget fits routing + 1 segment, NOT routing + 2 segments.
	budget := routingCharge + segChargeAfter + 1024
	cache := newCallTraceReaderCacheWithBudget(dir, 64, 16, budget)
	defer func() { _ = cache.Close() }()

	// Borrow routing first (making it oldest in routingLRU) and release.
	r1, relR1, err := cache.borrowRouting(routingRef)
	if err != nil || r1 == nil {
		t.Fatalf("borrowRouting: %v", err)
	}
	relR1()

	// Borrow seg1, materialize lazy blockTxTable, and release.
	s1, relS1, err := cache.borrowSegment(segRef1)
	if err != nil || s1 == nil {
		t.Fatalf("borrowSegment(1): %v", err)
	}
	if _, err := s1.ensureBlockTxTable(); err != nil {
		relS1()
		t.Fatalf("ensureBlockTxTable(1): %v", err)
	}
	relS1()

	// Borrow seg2 — exceeds budget (routing + seg1 + seg2 > budget).
	// Eviction must evict seg1 (.cti) BEFORE routing (.ctr)!
	s2, relS2, err := cache.borrowSegment(segRef2)
	if err != nil || s2 == nil {
		t.Fatalf("borrowSegment(2): %v", err)
	}
	relS2()

	_, _, openFDs, residentBytes, _, _, evictions := cache.stats()
	if evictions == 0 {
		t.Fatal("expected byte-budget eviction when borrowing second segment")
	}
	if residentBytes > budget {
		t.Fatalf("residentBytes=%d exceeds budget=%d", residentBytes, budget)
	}
	if openFDs != 2 {
		t.Fatalf("openFDs=%d, want 2 (1 routing + 1 segment)", openFDs)
	}
	// Routing must still be a cache hit (not evicted ahead of .cti).
	hitsBefore, _, _, _, _, _, _ := cache.stats()
	_, relR2, err := cache.borrowRouting(routingRef)
	if err != nil {
		t.Fatalf("borrowRouting(2): %v", err)
	}
	relR2()
	hitsAfter, _, _, _, _, _, _ := cache.stats()
	if hitsAfter != hitsBefore+1 {
		t.Fatalf("expected .ctr routing shard to stay cached (hits %d -> %d)", hitsBefore, hitsAfter)
	}

	// Negative budget disables caching cleanly.
	disabled := newCallTraceReaderCacheWithBudget(dir, -1, -1, -1)
	defer func() { _ = disabled.Close() }()
	_, relD, err := disabled.borrowSegment(segRef1)
	if err != nil {
		t.Fatalf("disabled borrowSegment: %v", err)
	}
	relD()
	_, _, dOpen, dBytes, _, _, _ := disabled.stats()
	if dOpen != 0 || dBytes != 0 {
		t.Fatalf("disabled cache retained openFDs=%d bytes=%d, want 0/0", dOpen, dBytes)
	}

	// Verify ImmutableReadCacheConfigForHeapLimit scales CallTrace budget cleanly.
	small := ImmutableReadCacheConfigForHeapLimit(1 << 30)
	if small.CallTraceMaxBytes < 8<<20 || small.CallTraceMaxBytes >= DefaultImmutableCallTraceCacheBytes {
		t.Fatalf("1GiB scaled CallTraceMaxBytes=%d out of expected [8MiB, 64MiB)", small.CallTraceMaxBytes)
	}
	full := ImmutableReadCacheConfigForHeapLimit(8 << 30)
	if full != DefaultImmutableReadCacheConfig() {
		t.Fatalf("8GiB config should match full defaults: got=%+v", full)
	}
}

func TestEventLogBuildReplayClosesSnapshotEarlyAfterPass1(t *testing.T) {
	row := EventLog{
		BlockNum:  1,
		TxIndex:   0,
		LogIndex:  0,
		BlockHash: common.Hash{31: 1},
		Address:   common.BytesToAddress(eventLogTestAddress(0x01)),
		Log:       &corepb.TransactionInfo_Log{Address: eventLogTestAddress(0x01), Data: []byte{1, 2, 3}},
	}
	closed := 0
	replay := &eventLogBuildReplay{
		EventLogReader: eventLogRowsReader{rows: []EventLog{row}},
		limit:          eventLogReplayMemory,
		onPass1CleanDone: func() error {
			closed++
			return nil
		},
	}
	if err := replay.IterateEventLogs(1, 1, EventLogFilter{}, func(EventLog) (bool, error) { return true, nil }); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if closed != 1 {
		t.Fatalf("expected snapshot closed immediately after clean pass 1, got closed=%d", closed)
	}
	var pass2Rows int
	if err := replay.IterateEventLogs(1, 1, EventLogFilter{}, func(EventLog) (bool, error) { pass2Rows++; return true, nil }); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if pass2Rows != 1 {
		t.Fatalf("pass 2 saw %d rows, want 1", pass2Rows)
	}

	// On overflow, snapshot must NOT close early because Pass 2 re-reads source.
	closedOverflow := 0
	overflowReplay := &eventLogBuildReplay{
		EventLogReader: eventLogRowsReader{rows: []EventLog{row}},
		limit:          1, // forces immediate overflow
		onPass1CleanDone: func() error {
			closedOverflow++
			return nil
		},
	}
	if err := overflowReplay.IterateEventLogs(1, 1, EventLogFilter{}, func(EventLog) (bool, error) { return true, nil }); err != nil {
		t.Fatalf("overflow pass 1: %v", err)
	}
	if closedOverflow != 0 || !overflowReplay.overflow {
		t.Fatalf("overflow pass 1 closed=%d overflow=%v, want 0/true", closedOverflow, overflowReplay.overflow)
	}
}
