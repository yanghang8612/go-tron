package snapshots

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func buildTestCallTraceSegAndRouting(t *testing.T, dir string) (SegmentRef, SegmentRef) {
	t.Helper()
	var addr common.AccountID
	addr[19] = 0x42
	rec := &rawdb.CallTraceBlockRecord{
		BlockNum: 1,
		TxCount:  1,
		Entries: []rawdb.CallTraceBlockEntry{
			{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
		},
	}
	segRef, err := BuildCallTraceSegmentFromRecords(dir, 1, 1, common.Hash{1}, []*rawdb.CallTraceBlockRecord{rec}, []uint64{1})
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRecords: %v", err)
	}
	routingRef, err := BuildCallTraceRoutingShard(context.Background(), dir, []SegmentRef{segRef})
	if err != nil {
		t.Fatalf("BuildCallTraceRoutingShard: %v", err)
	}
	return segRef, routingRef
}

// Regression test for P1-B: beginEvictImmutableReadCachesForPath must evict
// callTraceReaderCache entries and enforce the retiring barrier (including for
// newly registered caches and resolved symlink aliases) until finish() runs.
func TestImmutableReadCacheBeginEvictPathRetiresCallTraceCache(t *testing.T) {
	dir := t.TempDir()
	segRef, routingRef := buildTestCallTraceSegAndRouting(t, dir)

	cache := newImmutableReadCache(dir, ImmutableReadCacheConfig{
		CallTraceMaxReaders:        8,
		CallTraceRoutingMaxReaders: 8,
		CallTraceMaxBytes:          16 << 20,
	})
	defer cache.Close()

	// Warm both segment and routing entries.
	_, relSeg, err := cache.callTrace.borrowSegment(segRef)
	if err != nil {
		t.Fatalf("borrowSegment warm: %v", err)
	}
	relSeg()
	// Double release must be idempotent and never corrupt refs.
	relSeg()

	_, relRouting, err := cache.callTrace.borrowRouting(routingRef)
	if err != nil {
		t.Fatalf("borrowRouting warm: %v", err)
	}
	relRouting()
	relRouting()

	if st := cache.Stats(); st.CallTraceOpenFDs != 2 {
		t.Fatalf("warm CallTraceOpenFDs = %d, want 2", st.CallTraceOpenFDs)
	}

	// Begin retirement for both files through the registry barrier used by
	// retired segment reclamation (os.Remove path).
	finishSeg := beginEvictImmutableReadCachesForPath(dir, segRef.Path)
	finishRouting := beginEvictImmutableReadCachesForPath(dir, routingRef.Path)

	if st := cache.Stats(); st.CallTraceOpenFDs != 0 {
		t.Fatalf("after beginEvict CallTraceOpenFDs = %d, want 0", st.CallTraceOpenFDs)
	}

	// While retiring, borrows must NOT re-admit handles into the cache.
	_, relSegRetiring, err := cache.callTrace.borrowSegment(segRef)
	if err != nil {
		t.Fatalf("borrowSegment while retiring: %v", err)
	}
	relSegRetiring()
	relSegRetiring()

	_, relRoutingRetiring, err := cache.callTrace.borrowRouting(routingRef)
	if err != nil {
		t.Fatalf("borrowRouting while retiring: %v", err)
	}
	relRoutingRetiring()

	if st := cache.Stats(); st.CallTraceOpenFDs != 0 {
		t.Fatalf("borrowing while retiring admitted entry: CallTraceOpenFDs = %d", st.CallTraceOpenFDs)
	}

	// A cache registered mid-retire must inherit the retiring barrier into callTrace.
	midCache := newImmutableReadCache(dir, ImmutableReadCacheConfig{
		CallTraceMaxReaders:        8,
		CallTraceRoutingMaxReaders: 8,
		CallTraceMaxBytes:          16 << 20,
	})
	defer midCache.Close()

	_, relMid, err := midCache.callTrace.borrowSegment(segRef)
	if err != nil {
		t.Fatalf("midCache borrowSegment while retiring: %v", err)
	}
	relMid()
	if st := midCache.Stats(); st.CallTraceOpenFDs != 0 {
		t.Fatalf("midCache failed to inherit callTrace retiring barrier: CallTraceOpenFDs = %d", st.CallTraceOpenFDs)
	}

	// Finish retirement: subsequent borrows may cache again if files still exist.
	finishSeg()
	finishRouting()

	_, relAfterSeg, err := cache.callTrace.borrowSegment(segRef)
	if err != nil {
		t.Fatalf("borrowSegment after finish: %v", err)
	}
	relAfterSeg()
	_, relAfterRouting, err := cache.callTrace.borrowRouting(routingRef)
	if err != nil {
		t.Fatalf("borrowRouting after finish: %v", err)
	}
	relAfterRouting()

	if st := cache.Stats(); st.CallTraceOpenFDs != 2 {
		t.Fatalf("after finish CallTraceOpenFDs = %d, want 2", st.CallTraceOpenFDs)
	}

	// Symlink alias eviction: evicting a symlink alias pointing to the same
	// physical file must evict the canonical cached entry via physPath matching.
	aliasRel := "alias-seg.cti"
	if err := os.Symlink(filepath.Join(dir, segRef.Path), filepath.Join(dir, aliasRel)); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	finishAlias := beginEvictImmutableReadCachesForPath(dir, aliasRel)
	if st := cache.Stats(); st.CallTraceOpenFDs != 1 {
		t.Fatalf("symlink alias beginEvict did not evict canonical segment: CallTraceOpenFDs = %d, want 1", st.CallTraceOpenFDs)
	}
	finishAlias()

	// Two-borrower concurrent eviction + duplicate release safety: retiring a
	// cached segment while two borrowers hold it must keep the reader open for
	// borrower 2 even if borrower 1 calls release() twice.
	seg1, rel1, err := cache.callTrace.borrowSegment(segRef)
	if err != nil {
		t.Fatalf("borrowSegment borrower 1: %v", err)
	}
	seg2, rel2, err := cache.callTrace.borrowSegment(segRef)
	if err != nil {
		t.Fatalf("borrowSegment borrower 2: %v", err)
	}
	if seg1 != seg2 {
		t.Fatal("expected two concurrent borrows of same segment to share cached reader")
	}
	finishTwo := beginEvictImmutableReadCachesForPath(dir, segRef.Path)
	// Borrower 1 calls release twice; borrower 2's ref must remain intact.
	rel1()
	rel1()
	var addr common.AccountID
	addr[19] = 0x42
	hits := 0
	if _, err := seg2.IterateAddress(context.Background(), addr, 1, 1, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		hits++
		return true, nil
	}); err != nil || hits != 1 {
		t.Fatalf("borrower 2 failed after borrower 1 duplicate release: hits=%d err=%v", hits, err)
	}
	if st := cache.Stats(); st.CallTraceRetiredFDs != 1 {
		t.Fatalf("expected 1 retired FD while borrower 2 active, got %d", st.CallTraceRetiredFDs)
	}
	rel2()
	rel2()
	finishTwo()
	if st := cache.Stats(); st.CallTraceRetiredFDs != 0 {
		t.Fatalf("expected 0 retired FDs after final release, got %d", st.CallTraceRetiredFDs)
	}

	// IterateColdCallTraces on an unpinned Manager must hold the shared
	// historyReadLeaseGate across the full multi-segment visit so concurrent
	// physical retirement defers cleanly instead of unlinking unborrowed segments.
	if _, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{segRef, routingRef}); err != nil {
		t.Fatalf("Integrate: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer mgr.Close()
	visited := 0
	if err := mgr.IterateColdCallTraces(context.Background(), addr, 1, 1, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		visited++
		if unlock, ok := tryHistoryRetirement(); ok {
			unlock()
			t.Fatal("tryHistoryRetirement succeeded during IterateColdCallTraces (missing read lease)")
		}
		return true, nil
	}); err != nil || visited != 1 {
		t.Fatalf("IterateColdCallTraces visited=%d err=%v", visited, err)
	}
	if unlock, ok := tryHistoryRetirement(); !ok {
		t.Fatal("historyReadLeaseGate leaked after IterateColdCallTraces returned")
	} else {
		unlock()
	}
}
