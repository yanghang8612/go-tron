package snapshots

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
)

func TestImmutableReadCacheBudgetRebalanceInvariants(t *testing.T) {
	def := DefaultImmutableReadCacheConfig()
	if def.MetadataRoutingMaxBytes != 24<<20 {
		t.Fatalf("MetadataRoutingMaxBytes = %d, want 24 MiB", def.MetadataRoutingMaxBytes)
	}
	if def.SegmentMaxReaders != 1024 || def.SegmentMaxBytes != 128<<20 {
		t.Fatalf("Segment defaults = (%d readers, %d bytes), want (1024, 128 MiB)", def.SegmentMaxReaders, def.SegmentMaxBytes)
	}
	if def.EventLogMaxReaders != 64 || def.EventLogMaxBytes != 104<<20 {
		t.Fatalf("EventLog defaults = (%d readers, %d bytes), want (64, 104 MiB)", def.EventLogMaxReaders, def.EventLogMaxBytes)
	}
	if got := def.TotalBudgetBytes(); got != 864<<20 {
		t.Fatalf("TotalBudgetBytes = %d, want exact 864 MiB (%d)", got, 864<<20)
	}
}

func TestVerifyEventLogCompanionChecksumsParallel(t *testing.T) {
	dir := t.TempDir()
	var eventRefs []SegmentRef
	for i := uint64(0); i < 4; i++ {
		blk := i*2 + 1
		row := eventLogV3TestRow(blk, 0, 0, common.BytesToAddress(eventLogTestAddress(byte(0x10+i))),
			common.Hash{byte(0x20 + i)}, common.Hash{byte(0x30 + i)}, common.Hash{byte(0x40 + i)}, []byte{byte(i + 1)})
		ref, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: []EventLog{row}}, dir, fmt.Sprintf("log/par-%d.seg", i), blk, blk+1)
		if err != nil {
			t.Fatal(err)
		}
		eventRefs = append(eventRefs, ref)
	}
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, eventRefs, "log/par.idx")
	if err != nil {
		t.Fatal(err)
	}
	record, err := eventLogVerificationRecordFor(indexRef, eventRefs)
	if err != nil {
		t.Fatal(err)
	}

	if err := verifyEventLogCompanionChecksumsContext(context.Background(), dir, record); err != nil {
		t.Fatalf("parallel companion checksum verification failed: %v", err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := verifyEventLogCompanionChecksumsContext(canceledCtx, dir, record); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled context err = %v, want context.Canceled", err)
	}

	// Corrupt one companion in place while preserving size and mtime.
	targetPath := filepath.Join(dir, eventRefs[2].Path)
	before, err := os.Stat(targetPath)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(targetPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(targetPath, before.ModTime(), before.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := verifyEventLogCompanionChecksumsContext(context.Background(), dir, record); err == nil {
		t.Fatal("parallel companion checksum verification accepted corrupted segment")
	}
}

func TestManagerStartEventLogVerificationPrewarm(t *testing.T) {
	dir := t.TempDir()
	var manifestRefs []SegmentRef
	type pair struct {
		ev  SegmentRef
		idx SegmentRef
	}
	var pairs []pair
	for i := uint64(0); i < 3; i++ {
		blk := i*10 + 1
		row := eventLogV3TestRow(blk, 0, 0, common.BytesToAddress(eventLogTestAddress(byte(0x50+i))),
			common.Hash{byte(0x60 + i)}, common.Hash{byte(0x70 + i)}, common.Hash{byte(0x80 + i)}, []byte{byte(i + 1)})
		evRef, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: []EventLog{row}}, dir, fmt.Sprintf("log/prewarm-%d.seg", i), blk, blk+9)
		if err != nil {
			t.Fatal(err)
		}
		idxRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{evRef}, fmt.Sprintf("log/prewarm-%d.idx", i))
		if err != nil {
			t.Fatal(err)
		}
		pairs = append(pairs, pair{ev: evRef, idx: idxRef})
		manifestRefs = append(manifestRefs, evRef, idxRef)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, manifestRefs)); err != nil {
		t.Fatal(err)
	}

	// Persist proofs for pairs[0] and pairs[2] only; leave pairs[1] without a
	// persistent proof so Phase 1 skips it and Phase 2 backfills it cleanly.
	seedCache := NewChainFreezerVerificationCache(dir)
	for _, idx := range []int{0, 2} {
		if _, _, err := seedCache.verifyEventLogIndex(dir, pairs[idx].idx, []SegmentRef{pairs[idx].ev}); err != nil {
			t.Fatalf("seed proof %d: %v", idx, err)
		}
	}
	if err := seedCache.Flush(); err != nil {
		t.Fatalf("flush seed cache: %v", err)
	}

	// Simulate restart with a fresh cache loaded from disk.
	restartedCache := NewChainFreezerVerificationCache(dir)
	mgr, err := OpenManagerWithChainVerificationCache(dir, restartedCache)
	if err != nil {
		t.Fatalf("OpenManagerWithChainVerificationCache: %v", err)
	}
	defer mgr.Close()

	// Phase 1 direct prewarm still skips uncached pairs[1] cleanly.
	if bytesHashed, verified, err := restartedCache.prewarmEventLogIndexContext(context.Background(), dir, pairs[1].idx, []SegmentRef{pairs[1].ev}); err != nil || verified || bytesHashed != 0 {
		t.Fatalf("Phase-1 prewarmEventLogIndexContext on uncached pairs[1] = (%d, %t, %v), want (0, false, nil)", bytesHashed, verified, err)
	}

	// Pre-verify pairs[0] via foreground path to confirm prewarm skips it
	// without inflating EventMemoryHits.
	if _, route, err := restartedCache.verifyEventLogIndex(dir, pairs[0].idx, []SegmentRef{pairs[0].ev}); err != nil || route != chainFreezerVerificationPersistent {
		t.Fatalf("foreground verify pairs[0]: route=%v err=%v", route, err)
	}
	beforeStats := restartedCache.Stats()
	if beforeStats.EventPersistentHits != 1 || beforeStats.EventMemoryHits != 0 {
		t.Fatalf("unexpected pre-prewarm stats: %+v", beforeStats)
	}

	stop := mgr.StartEventLogVerificationPrewarm(context.Background())
	// Wait for BOTH Phase 1 (pairs[2]) and Phase 2 backfill (pairs[1]) to finish.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := restartedCache.Stats()
		if st.EventPersistentHits >= 2 && st.EventFullVerified >= 1 && st.EventEntries == 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	stop()

	afterStats := restartedCache.Stats()
	if afterStats.EventPersistentHits != 2 {
		t.Fatalf("EventPersistentHits after prewarm = %d, want 2 (pairs[0] + pairs[2])", afterStats.EventPersistentHits)
	}
	if afterStats.EventMemoryHits != 0 {
		t.Fatalf("prewarm inflated EventMemoryHits = %d, want 0", afterStats.EventMemoryHits)
	}
	if afterStats.EventFullVerified != 1 {
		t.Fatalf("Phase-2 backfill EventFullVerified = %d, want 1 (pairs[1])", afterStats.EventFullVerified)
	}
	if afterStats.EventEntries != 3 {
		t.Fatalf("EventEntries after Phase-2 backfill = %d, want 3", afterStats.EventEntries)
	}

	// Subsequent RPC queries on BOTH pairs[2] (Phase 1) and pairs[1] (Phase 2)
	// must hit memory immediately without synchronous full verification!
	if _, route, err := restartedCache.verifyEventLogIndexForView(dir, pairs[2].idx, []SegmentRef{pairs[2].ev}, true); err != nil || route != chainFreezerVerificationMemory {
		t.Fatalf("post-prewarm verify pairs[2]: route=%v err=%v", route, err)
	}
	if _, route, err := restartedCache.verifyEventLogIndexForView(dir, pairs[1].idx, []SegmentRef{pairs[1].ev}, true); err != nil || route != chainFreezerVerificationMemory {
		t.Fatalf("post-backfill verify pairs[1]: route=%v err=%v", route, err)
	}
	if got := restartedCache.Stats(); got.EventFullVerified != 1 || got.EventMemoryHits != 2 {
		t.Fatalf("post-query stats = %+v, want EventFullVerified=1 EventMemoryHits=2", got)
	}

	// Reload from disk after Phase-2 backfill to verify .chain-freezer-verification-v1.json
	// self-healed and serves persistent hits on restart (EventFullVerified == 0).
	reloaded := NewChainFreezerVerificationCache(dir)
	if err := reloaded.LoadError(); err != nil {
		t.Fatalf("reload cache after Phase-2 backfill: %v", err)
	}
	if got := reloaded.Stats(); got.EventEntries != 3 {
		t.Fatalf("reloaded EventEntries = %d, want 3", got.EventEntries)
	}
	if _, route, err := reloaded.verifyEventLogIndexForView(dir, pairs[1].idx, []SegmentRef{pairs[1].ev}, false); err != nil || route != chainFreezerVerificationPersistent {
		t.Fatalf("reloaded pairs[1]: route=%v err=%v, want persistent hit", route, err)
	}
	if got := reloaded.Stats(); got.EventFullVerified != 0 || got.EventPersistentHits != 1 {
		t.Fatalf("reloaded stats = %+v, want full=0 persistent_hits=1", got)
	}
}

func TestVerifyEventLogIndexRetriesAfterCancelledPeerPrewarmFlight(t *testing.T) {
	dir, _, ref, index := pinnedVerificationFixture(t)
	seedCache := NewChainFreezerVerificationCache(dir)
	if _, _, err := seedCache.verifyEventLogIndex(dir, index, []SegmentRef{ref}); err != nil {
		t.Fatalf("seed proof: %v", err)
	}
	if err := seedCache.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	cache := NewChainFreezerVerificationCache(dir)
	prewarmCtx, prewarmCancel := context.WithCancel(context.Background())
	defer prewarmCancel()

	enteredHash := make(chan struct{})
	releaseHash := make(chan struct{})
	var hookOnce sync.Once
	origHook := testDuringImmutableFileHashHook
	testDuringImmutableFileHashHook = func(string) {
		hookOnce.Do(func() {
			close(enteredHash)
			<-releaseHash
		})
	}
	defer func() { testDuringImmutableFileHashHook = origHook }()

	prewarmDone := make(chan error, 1)
	go func() {
		_, _, err := cache.prewarmEventLogIndexContext(prewarmCtx, dir, index, []SegmentRef{ref})
		prewarmDone <- err
	}()

	<-enteredHash

	// Start a foreground RPC that joins prewarm's in-flight entry.
	rpcDone := make(chan struct {
		route chainFreezerVerificationRoute
		err   error
	}, 1)
	go func() {
		_, route, err := cache.verifyEventLogIndex(dir, index, []SegmentRef{ref})
		rpcDone <- struct {
			route chainFreezerVerificationRoute
			err   error
		}{route: route, err: err}
	}()

	// Give the RPC goroutine a moment to attach to the active flight, then cancel
	// prewarm and unblock the hook.
	time.Sleep(20 * time.Millisecond)
	prewarmCancel()
	close(releaseHash)

	// Wait for both prewarm and foreground RPC; foreground RPC must succeed
	// regardless of whether prewarm finished before or after observing cancel.
	<-prewarmDone
	res := <-rpcDone
	if res.err != nil {
		t.Fatalf("foreground RPC failed after peer prewarm cancellation: %v", res.err)
	}
	if res.route != chainFreezerVerificationMemory && res.route != chainFreezerVerificationPersistent {
		t.Fatalf("unexpected foreground verification route: %v", res.route)
	}
}

func TestManagerCloseStopsPrewarmCleanly(t *testing.T) {
	dir, _, ref, index := pinnedVerificationFixture(t)
	seedCache := NewChainFreezerVerificationCache(dir)
	if _, _, err := seedCache.verifyEventLogIndex(dir, index, []SegmentRef{ref}); err != nil {
		t.Fatal(err)
	}
	if err := seedCache.Flush(); err != nil {
		t.Fatal(err)
	}

	restartedCache := NewChainFreezerVerificationCache(dir)
	mgr, err := OpenManagerWithChainVerificationCache(dir, restartedCache)
	if err != nil {
		t.Fatal(err)
	}
	stop1 := mgr.StartEventLogVerificationPrewarm(context.Background())
	stop2 := mgr.StartEventLogVerificationPrewarm(context.Background())
	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	stop1()
	stop2()
	// Starting after Close must be a safe no-op.
	stop3 := mgr.StartEventLogVerificationPrewarm(context.Background())
	stop3()
}

func TestVerifyEventLogCompanionChecksumsMidFlightCancelNoAdmission(t *testing.T) {
	dir := t.TempDir()
	var eventRefs []SegmentRef
	for i := uint64(0); i < 6; i++ {
		blk := i*2 + 1
		row := eventLogV3TestRow(blk, 0, 0, common.BytesToAddress(eventLogTestAddress(byte(0x90+i))),
			common.Hash{byte(0xa0 + i)}, common.Hash{byte(0xb0 + i)}, common.Hash{byte(0xc0 + i)}, []byte{byte(i + 1)})
		ref, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: []EventLog{row}}, dir, fmt.Sprintf("log/cancel-%d.seg", i), blk, blk+1)
		if err != nil {
			t.Fatal(err)
		}
		eventRefs = append(eventRefs, ref)
	}
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, eventRefs, "log/cancel.idx")
	if err != nil {
		t.Fatal(err)
	}

	seed := NewChainFreezerVerificationCache(dir)
	if _, _, err := seed.verifyEventLogIndex(dir, indexRef, eventRefs); err != nil {
		t.Fatal(err)
	}
	if err := seed.Flush(); err != nil {
		t.Fatal(err)
	}

	cache := NewChainFreezerVerificationCache(dir)
	ctx, cancel := context.WithCancel(context.Background())
	var cancelOnce sync.Once
	origHook := testDuringImmutableFileHashHook
	testDuringImmutableFileHashHook = func(string) {
		cancelOnce.Do(cancel)
	}
	defer func() { testDuringImmutableFileHashHook = origHook }()

	if _, err := cache.verifyEventLogIndexReauthenticatedContext(ctx, dir, indexRef, eventRefs); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-flight cancel reauth err = %v, want context.Canceled", err)
	}
	cache.mu.Lock()
	admitted := len(cache.eventVerified)
	cache.mu.Unlock()
	if admitted != 0 {
		t.Fatalf("cancelled parallel verification admitted %d memory entries, want 0", admitted)
	}
}

func TestEventLogMemoryCacheRejectsSameSizeRestoredMtimeCorruption(t *testing.T) {
	dir, _, ref, index := pinnedVerificationFixture(t)
	seed := NewChainFreezerVerificationCache(dir)
	if _, _, err := seed.verifyEventLogIndex(dir, index, []SegmentRef{ref}); err != nil {
		t.Fatal(err)
	}
	if err := seed.Flush(); err != nil {
		t.Fatal(err)
	}

	cache := NewChainFreezerVerificationCache(dir)
	if _, verified, err := cache.prewarmEventLogIndexContext(context.Background(), dir, index, []SegmentRef{ref}); err != nil || !verified {
		t.Fatalf("prewarm: verified=%t err=%v", verified, err)
	}
	// Warm hit works before mutation.
	if _, route, err := cache.verifyEventLogIndex(dir, index, []SegmentRef{ref}); err != nil || route != chainFreezerVerificationMemory {
		t.Fatalf("pre-mutation memory hit: route=%v err=%v", route, err)
	}

	// Corrupt in place while preserving exact size and restoring exact mtime.
	path := filepath.Join(dir, ref.Path)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, before.ModTime(), before.ModTime()); err != nil {
		t.Fatal(err)
	}

	// Strong fingerprint (inode/ctime) must catch the corruption even after prewarm.
	if _, _, err := cache.verifyEventLogIndex(dir, index, []SegmentRef{ref}); err == nil {
		t.Fatal("prewarmed memory cache accepted same-size/restored-mtime corruption")
	}

	// Also verify fallback when OS change time is unavailable: prewarm skips and
	// verifyEventLogIndex never admits weak identity into memory.
	testForceNoChangeTime.Store(true)
	defer testForceNoChangeTime.Store(false)
	dir2, _, ref2, index2 := pinnedVerificationFixture(t)
	seed2 := NewChainFreezerVerificationCache(dir2)
	if _, _, err := seed2.verifyEventLogIndex(dir2, index2, []SegmentRef{ref2}); err != nil {
		t.Fatal(err)
	}
	if err := seed2.Flush(); err != nil {
		t.Fatal(err)
	}
	weakCache := NewChainFreezerVerificationCache(dir2)
	if _, verified, err := weakCache.prewarmEventLogIndexContext(context.Background(), dir2, index2, []SegmentRef{ref2}); err != nil || verified {
		t.Fatalf("weak identity prewarm: verified=%t err=%v, want (false, nil)", verified, err)
	}
	if _, route, err := weakCache.verifyEventLogIndex(dir2, index2, []SegmentRef{ref2}); err != nil || route != chainFreezerVerificationPersistent {
		t.Fatalf("weak identity first verify: route=%v err=%v", route, err)
	}
	if _, route, err := weakCache.verifyEventLogIndex(dir2, index2, []SegmentRef{ref2}); err != nil || route != chainFreezerVerificationPersistent {
		t.Fatalf("weak identity second verify should re-hash instead of memory hit: route=%v err=%v", route, err)
	}
}

func TestPrewarmRetiredFlightNeverReturnsZeroKeyToWaiter(t *testing.T) {
	dir, _, ref, index := pinnedVerificationFixture(t)
	seed := NewChainFreezerVerificationCache(dir)
	if _, _, err := seed.verifyEventLogIndex(dir, index, []SegmentRef{ref}); err != nil {
		t.Fatal(err)
	}
	if err := seed.Flush(); err != nil {
		t.Fatal(err)
	}

	cache := NewChainFreezerVerificationCache(dir)
	enteredHash := make(chan struct{})
	releaseHash := make(chan struct{})
	var hookOnce sync.Once
	origHook := testDuringImmutableFileHashHook
	testDuringImmutableFileHashHook = func(string) {
		hookOnce.Do(func() {
			close(enteredHash)
			<-releaseHash
		})
	}
	defer func() { testDuringImmutableFileHashHook = origHook }()

	prewarmDone := make(chan struct {
		verified bool
		err      error
	}, 1)
	go func() {
		_, verified, err := cache.prewarmEventLogIndexContext(context.Background(), dir, index, []SegmentRef{ref})
		prewarmDone <- struct {
			verified bool
			err      error
		}{verified: verified, err: err}
	}()

	<-enteredHash

	rpcDone := make(chan struct {
		key   eventLogVerificationKey
		route chainFreezerVerificationRoute
		err   error
	}, 1)
	go func() {
		key, route, err := cache.verifyEventLogIndex(dir, index, []SegmentRef{ref})
		rpcDone <- struct {
			key   eventLogVerificationKey
			route chainFreezerVerificationRoute
			err   error
		}{key: key, route: route, err: err}
	}()

	time.Sleep(20 * time.Millisecond)
	// Retire persistent records while prewarm flight is in progress.
	if err := cache.commitEventLogs(nil); err != nil {
		t.Fatalf("commitEventLogs(nil): %v", err)
	}
	close(releaseHash)

	pw := <-prewarmDone
	if pw.err != nil || pw.verified {
		t.Fatalf("retired prewarm = (verified=%t, err=%v), want (false, nil)", pw.verified, pw.err)
	}
	res := <-rpcDone
	if res.err != nil {
		t.Fatalf("foreground RPC after retired prewarm flight failed: %v", res.err)
	}
	if res.key == (eventLogVerificationKey{}) {
		t.Fatal("foreground RPC received zero key from retired prewarm flight")
	}
	if res.route != chainFreezerVerificationFull {
		t.Fatalf("foreground RPC route = %v, want full verification after retirement", res.route)
	}
}

func TestStartEventLogVerificationPrewarmPhase2BackfillsV8AndCancelsCleanly(t *testing.T) {
	t.Run("backfills_uncached_v8_segments_and_persists_above_defer_threshold", func(t *testing.T) {
		dir := t.TempDir()
		prevThreshold := chainFreezerEventPersistDeferThreshold
		prevInterval := chainFreezerEventPersistInterval
		chainFreezerEventPersistDeferThreshold = 2
		chainFreezerEventPersistInterval = time.Hour
		t.Cleanup(func() {
			chainFreezerEventPersistDeferThreshold = prevThreshold
			chainFreezerEventPersistInterval = prevInterval
		})

		type pair struct {
			ev  SegmentRef
			idx SegmentRef
		}
		const count = 6
		pairs := make([]pair, 0, count)
		manifestRefs := make([]SegmentRef, 0, count*2)
		for i := uint64(0); i < count; i++ {
			from := i*10 + 1
			to := from + 9
			row := eventLogV3TestRow(
				from,
				0,
				0,
				common.BytesToAddress(eventLogTestAddress(byte(0x30+i))),
				common.Hash{byte(0x40 + i)},
				common.Hash{byte(0x50 + i)},
				common.Hash{byte(0x60 + i)},
				[]byte{byte(i + 1)},
			)
			evRef, idxRef, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: []EventLog{row}}, dir, from, to, 1)
			if err != nil {
				t.Fatalf("build V8 pair %d: %v", i, err)
			}
			pairs = append(pairs, pair{ev: evRef, idx: idxRef})
			manifestRefs = append(manifestRefs, evRef, idxRef)
		}
		if err := PublishManifest(dir, NewManifest(0, 0, manifestRefs)); err != nil {
			t.Fatal(err)
		}
		// Ensure no pre-existing verification cache file (simulates offline V8 upgrade before Track B1).
		if err := os.Remove(filepath.Join(dir, chainFreezerVerificationCacheFile)); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var visitedOrder []uint64
		prevHook := testBeforeEventLogBackfillSegmentHook
		testBeforeEventLogBackfillSegmentHook = func(ref SegmentRef) {
			mu.Lock()
			visitedOrder = append(visitedOrder, ref.ToTxNum)
			mu.Unlock()
		}
		defer func() { testBeforeEventLogBackfillSegmentHook = prevHook }()

		// Use 1 worker briefly to assert newest-first scheduling cleanly, then test default 2 workers below.
		prevWorkers := eventLogBackfillWorkers.Swap(1)
		defer eventLogBackfillWorkers.Store(prevWorkers)

		cache := NewChainFreezerVerificationCache(dir)
		mgr, err := OpenManagerWithChainVerificationCache(dir, cache)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		stop := mgr.StartEventLogVerificationPrewarm(context.Background())
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			cache.mu.Lock()
			dirty := cache.dirty
			cache.mu.Unlock()
			if cache.Stats().EventEntries == count && !dirty {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		stop()

		// Confirm newest-first dispatch order.
		mu.Lock()
		gotOrder := append([]uint64(nil), visitedOrder...)
		mu.Unlock()
		if len(gotOrder) != count {
			t.Fatalf("visited %d backfill segments, want %d", len(gotOrder), count)
		}
		for i := 1; i < len(gotOrder); i++ {
			if gotOrder[i] > gotOrder[i-1] {
				t.Fatalf("Phase-2 backfill not newest-first: %v", gotOrder)
			}
		}

		// Subsequent foreground queries MUST hit memory (0 additional full verifications!).
		beforeQuery := cache.Stats()
		if beforeQuery.EventFullVerified != count || beforeQuery.EventMemoryHits != 0 {
			t.Fatalf("unexpected post-backfill stats: %+v", beforeQuery)
		}
		for i, p := range pairs {
			if _, route, err := cache.verifyEventLogIndexForView(dir, p.idx, []SegmentRef{p.ev}, true); err != nil || route != chainFreezerVerificationMemory {
				t.Fatalf("post-backfill query %d: route=%v err=%v, want memory hit", i, route, err)
			}
		}
		afterQuery := cache.Stats()
		if afterQuery.EventMemoryHits != count || afterQuery.EventFullVerified != beforeQuery.EventFullVerified {
			t.Fatalf("post-query stats = %+v, want EventMemoryHits=%d EventFullVerified=%d", afterQuery, count, beforeQuery.EventFullVerified)
		}

		// Reload from disk: ALL count entries must be durably persisted even
		// though count > chainFreezerEventPersistDeferThreshold!
		reloaded := NewChainFreezerVerificationCache(dir)
		if err := reloaded.LoadError(); err != nil {
			t.Fatalf("reload verification cache: %v", err)
		}
		if stats := reloaded.Stats(); stats.EventEntries != count {
			t.Fatalf("reloaded EventEntries = %d, want %d", stats.EventEntries, count)
		}
		for i, p := range pairs {
			if _, route, err := reloaded.verifyEventLogIndexForView(dir, p.idx, []SegmentRef{p.ev}, false); err != nil || route != chainFreezerVerificationPersistent {
				t.Fatalf("reloaded V8 pair %d: route=%v err=%v, want persistent hit", i, route, err)
			}
		}
		if stats := reloaded.Stats(); stats.EventFullVerified != 0 || stats.EventPersistentHits != count {
			t.Fatalf("reloaded V8 stats = %+v, want full=0 persistent_hits=%d", stats, count)
		}
	})

	t.Run("respects_clean_cancellation_and_skips_retired_segments", func(t *testing.T) {
		dir := t.TempDir()
		const count = 6
		type pair struct {
			ev  SegmentRef
			idx SegmentRef
		}
		pairs := make([]pair, 0, count)
		manifestRefs := make([]SegmentRef, 0, count*2)
		for i := uint64(0); i < count; i++ {
			from := i*10 + 1
			to := from + 9
			row := eventLogV3TestRow(
				from,
				0,
				0,
				common.BytesToAddress(eventLogTestAddress(byte(0x70+i))),
				common.Hash{byte(0x80 + i)},
				common.Hash{byte(0x90 + i)},
				common.Hash{byte(0xa0 + i)},
				[]byte{byte(i + 1)},
			)
			evRef, idxRef, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: []EventLog{row}}, dir, from, to, 1)
			if err != nil {
				t.Fatalf("build V8 pair %d: %v", i, err)
			}
			pairs = append(pairs, pair{ev: evRef, idx: idxRef})
			manifestRefs = append(manifestRefs, evRef, idxRef)
		}
		if err := PublishManifest(dir, NewManifest(0, 0, manifestRefs)); err != nil {
			t.Fatal(err)
		}

		// Pause Phase-2 backfill on the first segment, retire segment 0 in manifest,
		// and verify cancellation returns cleanly without hanging or verifying all segments.
		enteredBackfill := make(chan struct{})
		releaseBackfill := make(chan struct{})
		var enterOnce sync.Once
		prevHook := testBeforeEventLogBackfillSegmentHook
		testBeforeEventLogBackfillSegmentHook = func(ref SegmentRef) {
			enterOnce.Do(func() {
				close(enteredBackfill)
				<-releaseBackfill
			})
		}
		defer func() { testBeforeEventLogBackfillSegmentHook = prevHook }()

		cache := NewChainFreezerVerificationCache(dir)
		mgr, err := OpenManagerWithChainVerificationCache(dir, cache)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		stop := mgr.StartEventLogVerificationPrewarm(context.Background())
		<-enteredBackfill

		// Cancel while Phase-2 worker is blocked; releasing the hook must let stop() finish immediately.
		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			stop()
		}()
		close(releaseBackfill)

		select {
		case <-stopDone:
		case <-time.After(5 * time.Second):
			t.Fatal("StartEventLogVerificationPrewarm stop() hung during Phase-2 cancellation")
		}
		if stats := cache.Stats(); stats.EventFullVerified >= count {
			t.Fatalf("cancelled Phase-2 verified all %d segments instead of stopping early", stats.EventFullVerified)
		}

		// Now retire pairs[0] in manifest.json and run a fresh Phase-2 pass:
		// Phase-2 must skip the retired segment cleanly and backfill only active pairs[1..count-1].
		testBeforeEventLogBackfillSegmentHook = nil
		var activeOnly []SegmentRef
		for i := 1; i < count; i++ {
			activeOnly = append(activeOnly, pairs[i].ev, pairs[i].idx)
		}
		nextManifest := NewManifest(0, 0, activeOnly)
		nextManifest.Generation = 2
		nextManifest.Retired = []SegmentRef{pairs[0].ev, pairs[0].idx}
		if err := PublishManifest(dir, nextManifest); err != nil {
			t.Fatal(err)
		}
		cache.pruneEventLogIndexRecords([]SegmentRef{pairs[0].idx})

		stop2 := mgr.StartEventLogVerificationPrewarm(context.Background())
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if cache.Stats().EventEntries == count-1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		stop2()
		if stats := cache.Stats(); stats.EventEntries != count-1 {
			t.Fatalf("after retired-skip backfill EventEntries = %d, want %d", stats.EventEntries, count-1)
		}
	})
}

func buildMultiRowV8PrewarmFixture(t *testing.T, dir string, totalRows int) (SegmentRef, SegmentRef) {
	t.Helper()
	rows := make([]EventLog, 0, totalRows)
	addr := common.BytesToAddress(eventLogTestAddress(0xaa))
	for i := 0; i < totalRows; i++ {
		blk := uint64(i/4) + 1
		txIdx := uint64(i % 4)
		var txHash, blkHash, topic common.Hash
		txHash[31] = byte(i)
		txHash[30] = byte(i >> 8)
		blkHash[31] = byte(blk)
		blkHash[30] = byte(blk >> 8)
		topic[31] = byte(i % 32)
		rows = append(rows, eventLogV3TestRow(blk, txIdx, 0, addr, txHash, blkHash, topic, []byte{byte(i), byte(i >> 8)}))
	}
	toBlock := uint64((totalRows-1)/4) + 1
	evRef, idxRef, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, toBlock, 1)
	if err != nil {
		t.Fatalf("build %d-row V8 fixture: %v", totalRows, err)
	}
	return evRef, idxRef
}

func TestCheckEventLogSegmentContextAbortsMidRowPassOnCancel(t *testing.T) {
	dir := t.TempDir()
	const totalRows = 1024
	evRef, idxRef := buildMultiRowV8PrewarmFixture(t, dir, totalRows)
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{evRef, idxRef})); err != nil {
		t.Fatal(err)
	}

	t.Run("pass1_row_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var maxPass1Row atomic.Int64
		var enteredPass2 atomic.Bool
		prevHook := testOnEventLogV3CheckRowHook
		testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
			if pass == 1 {
				maxPass1Row.Store(int64(row))
				if row == 10 {
					cancel()
				}
			} else if pass == 2 {
				enteredPass2.Store(true)
			}
		}
		defer func() { testOnEventLogV3CheckRowHook = prevHook }()

		err := CheckEventLogSegmentContext(ctx, dir, evRef)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CheckEventLogSegmentContext pass-1 cancel err = %v, want context.Canceled", err)
		}
		if enteredPass2.Load() {
			t.Fatal("CheckEventLogSegmentContext entered pass 2 after pass-1 cancellation")
		}
		if got := maxPass1Row.Load(); got >= 512 {
			t.Fatalf("CheckEventLogSegmentContext scanned to row %d (of %d) instead of aborting promptly on cancel", got, totalRows)
		}
	})

	t.Run("pass2_row_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var maxPass2Row atomic.Int64
		prevHook := testOnEventLogV3CheckRowHook
		testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
			if pass == 2 {
				maxPass2Row.Store(int64(row))
				if row == 10 {
					cancel()
				}
			}
		}
		defer func() { testOnEventLogV3CheckRowHook = prevHook }()

		err := CheckEventLogSegmentContext(ctx, dir, evRef)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CheckEventLogSegmentContext pass-2 cancel err = %v, want context.Canceled", err)
		}
		if got := maxPass2Row.Load(); got >= 512 {
			t.Fatalf("CheckEventLogSegmentContext pass 2 scanned to row %d (of %d) instead of aborting promptly on cancel", got, totalRows)
		}
	})

	t.Run("phase2_backfill_aborts_mid_segment_on_stop", func(t *testing.T) {
		inPass1 := make(chan struct{})
		releasePass1 := make(chan struct{})
		var enterOnce sync.Once
		var maxPass1Row atomic.Int64
		var enteredPass2 atomic.Bool
		prevHook := testOnEventLogV3CheckRowHook
		testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
			if pass == 1 {
				maxPass1Row.Store(int64(row))
				if row == 10 {
					enterOnce.Do(func() {
						close(inPass1)
						<-releasePass1
					})
				}
			} else if pass == 2 {
				enteredPass2.Store(true)
			}
		}
		defer func() { testOnEventLogV3CheckRowHook = prevHook }()

		cache := NewChainFreezerVerificationCache(dir)
		mgr, err := OpenManagerWithChainVerificationCache(dir, cache)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		stop := mgr.StartEventLogVerificationPrewarm(context.Background())
		<-inPass1

		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			stop()
		}()
		// Give stop() a moment to cancel runCtx before releasing row 10 so the
		// very next row-pass boundary observes context.Canceled immediately.
		time.Sleep(15 * time.Millisecond)
		close(releasePass1)

		select {
		case <-stopDone:
		case <-time.After(3 * time.Second):
			t.Fatal("stop() blocked instead of aborting Phase-2 mid-segment")
		}
		if enteredPass2.Load() {
			t.Fatal("Phase-2 backfill continued into row pass 2 after stop()")
		}
		if got := maxPass1Row.Load(); got >= 512 {
			t.Fatalf("Phase-2 backfill scanned to pass-1 row %d (of %d) after stop()", got, totalRows)
		}
		if stats := cache.Stats(); stats.EventEntries != 0 {
			t.Fatalf("cancelled Phase-2 admitted %d persistent entries, want 0", stats.EventEntries)
		}
		cache.mu.Lock()
		memVerified := len(cache.eventVerified)
		cache.mu.Unlock()
		if memVerified != 0 {
			t.Fatalf("cancelled Phase-2 admitted %d memory entries, want 0", memVerified)
		}
	})
}

func TestPhase2BackfillDoesNotRepopulateRetiredUncachedSegment(t *testing.T) {
	t.Run("prune_index_path_during_uncached_flight", func(t *testing.T) {
		dir := t.TempDir()
		evRef, idxRef := buildMultiRowV8PrewarmFixture(t, dir, 64)
		if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{evRef, idxRef})); err != nil {
			t.Fatal(err)
		}

		// Step 1: Start Phase-2 verification on an uncached pair (NOT in eventPersistent).
		inVerify := make(chan struct{})
		releaseVerify := make(chan struct{})
		var pauseOnce sync.Once
		prevHook := testOnEventLogV3CheckRowHook
		testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
			if pass == 1 && row == 0 {
				pauseOnce.Do(func() {
					close(inVerify)
					<-releaseVerify
				})
			}
		}
		defer func() { testOnEventLogV3CheckRowHook = prevHook }()

		cache := NewChainFreezerVerificationCache(dir)
		mgr, err := OpenManagerWithChainVerificationCache(dir, cache)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		stop := mgr.StartEventLogVerificationPrewarm(context.Background())

		// Step 2: Pause mid-verification while flight is active and pair is absent from eventPersistent.
		<-inVerify
		if stats := cache.Stats(); stats.EventEntries != 0 {
			close(releaseVerify)
			stop()
			t.Fatalf("precondition failed: expected 0 persistent entries before prune, got %d", stats.EventEntries)
		}

		// Step 3: Compaction retires the old index path while retaining files on disk.
		cache.pruneEventLogIndexRecords([]SegmentRef{idxRef})

		// Step 4: Resume verification and wait for Phase-2 to finish cleanly.
		close(releaseVerify)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			mgr.prewarmMu.Lock()
			done := mgr.prewarmDone == nil
			mgr.prewarmMu.Unlock()
			if done {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		stop()

		// Retired pair MUST NOT be admitted to memory or persistent sidecar!
		if stats := cache.Stats(); stats.EventEntries != 0 || stats.EventFullVerified != 0 {
			t.Fatalf("retired uncached pair admitted into cache: stats=%+v", stats)
		}
		cache.mu.Lock()
		memVerified := len(cache.eventVerified)
		cache.mu.Unlock()
		if memVerified != 0 {
			t.Fatalf("retired uncached pair admitted %d memory entries, want 0", memVerified)
		}
		if err := cache.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		reloaded := NewChainFreezerVerificationCache(dir)
		if stats := reloaded.Stats(); stats.EventEntries != 0 {
			t.Fatalf("retired uncached pair persisted to sidecar: EventEntries=%d", stats.EventEntries)
		}
	})

	t.Run("prune_source_path_during_uncached_flight", func(t *testing.T) {
		dir := t.TempDir()
		evRef, idxRef := buildMultiRowV8PrewarmFixture(t, dir, 64)
		if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{evRef, idxRef})); err != nil {
			t.Fatal(err)
		}

		inVerify := make(chan struct{})
		releaseVerify := make(chan struct{})
		var pauseOnce sync.Once
		prevHook := testOnEventLogV3CheckRowHook
		testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
			if pass == 1 && row == 0 {
				pauseOnce.Do(func() {
					close(inVerify)
					<-releaseVerify
				})
			}
		}
		defer func() { testOnEventLogV3CheckRowHook = prevHook }()

		cache := NewChainFreezerVerificationCache(dir)
		mgr, err := OpenManagerWithChainVerificationCache(dir, cache)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		stop := mgr.StartEventLogVerificationPrewarm(context.Background())
		<-inVerify

		// Prune by source event-log path while uncached backfill flight is in progress.
		cache.pruneEventLogSourceRecords([]SegmentRef{evRef})
		close(releaseVerify)

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			mgr.prewarmMu.Lock()
			done := mgr.prewarmDone == nil
			mgr.prewarmMu.Unlock()
			if done {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		stop()

		if stats := cache.Stats(); stats.EventEntries != 0 {
			t.Fatalf("source-pruned uncached pair admitted into cache: stats=%+v", stats)
		}
		cache.mu.Lock()
		memVerified := len(cache.eventVerified)
		cache.mu.Unlock()
		if memVerified != 0 {
			t.Fatalf("source-pruned uncached pair admitted %d memory entries, want 0", memVerified)
		}
	})

	t.Run("prune_before_flight_and_manifest_retire_without_prune", func(t *testing.T) {
		// Case A: pruneEventLogIndexRecords runs BEFORE uncached flight starts (t1 < t2).
		dirA := t.TempDir()
		evA, idxA := buildMultiRowV8PrewarmFixture(t, dirA, 32)
		cacheA := NewChainFreezerVerificationCache(dirA)
		cacheA.pruneEventLogIndexRecords([]SegmentRef{idxA})
		if cacheA.needsEventLogBackfill(dirA, idxA, []SegmentRef{evA}) {
			t.Fatal("needsEventLogBackfill returned true for pre-pruned index path")
		}
		if _, _, err := cacheA.verifyEventLogIndexContextWithOpts(context.Background(), dirA, idxA, []SegmentRef{evA}, true); err != nil {
			t.Fatalf("verifyEventLogIndexContextWithOpts: %v", err)
		}
		if stats := cacheA.Stats(); stats.EventEntries != 0 {
			t.Fatalf("pre-pruned pair admitted into persistent cache: stats=%+v", stats)
		}
		cacheA.mu.Lock()
		memA := len(cacheA.eventVerified)
		cacheA.mu.Unlock()
		if memA != 0 {
			t.Fatalf("pre-pruned pair admitted %d memory entries, want 0", memA)
		}

		// Case B: manifest retires segment mid-flight WITHOUT calling pruneEventLogIndexRecords.
		dirB := t.TempDir()
		evB, idxB := buildMultiRowV8PrewarmFixture(t, dirB, 32)
		if err := PublishManifest(dirB, NewManifest(0, 0, []SegmentRef{evB, idxB})); err != nil {
			t.Fatal(err)
		}
		inVerify := make(chan struct{})
		releaseVerify := make(chan struct{})
		var pauseOnce sync.Once
		prevHook := testOnEventLogV3CheckRowHook
		testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
			if pass == 1 && row == 0 {
				pauseOnce.Do(func() {
					close(inVerify)
					<-releaseVerify
				})
			}
		}
		defer func() { testOnEventLogV3CheckRowHook = prevHook }()

		cacheB := NewChainFreezerVerificationCache(dirB)
		mgrB, err := OpenManagerWithChainVerificationCache(dirB, cacheB)
		if err != nil {
			t.Fatal(err)
		}
		defer mgrB.Close()

		stopB := mgrB.StartEventLogVerificationPrewarm(context.Background())
		<-inVerify

		retiredManifest := NewManifest(0, 0, nil)
		retiredManifest.Generation = 2
		retiredManifest.Retired = []SegmentRef{evB, idxB}
		if err := PublishManifest(dirB, retiredManifest); err != nil {
			close(releaseVerify)
			stopB()
			t.Fatal(err)
		}
		close(releaseVerify)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			mgrB.prewarmMu.Lock()
			done := mgrB.prewarmDone == nil
			mgrB.prewarmMu.Unlock()
			if done {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		stopB()
		if stats := cacheB.Stats(); stats.EventEntries != 0 {
			t.Fatalf("manifest-retired pair admitted without prune call: stats=%+v", stats)
		}
		cacheB.mu.Lock()
		memB := len(cacheB.eventVerified)
		cacheB.mu.Unlock()
		if memB != 0 {
			t.Fatalf("manifest-retired pair admitted %d memory entries, want 0", memB)
		}
	})

	t.Run("bounded_pruned_path_tombstones", func(t *testing.T) {
		var set boundedPrunedStringSet
		total := maxPrunedEventVerificationRecords + 128
		for i := 0; i < total; i++ {
			set.add(fmt.Sprintf("event-log/seg-%06d.idx", i))
		}
		if len(set.entries) != maxPrunedEventVerificationRecords || len(set.order) != maxPrunedEventVerificationRecords {
			t.Fatalf("bounded tombstone sizes = (entries=%d, order=%d), want %d", len(set.entries), len(set.order), maxPrunedEventVerificationRecords)
		}
		if set.contains("event-log/seg-000000.idx") {
			t.Fatal("oldest tombstone was not evicted past cap")
		}
		if !set.contains(fmt.Sprintf("event-log/seg-%06d.idx", total-1)) {
			t.Fatal("newest tombstone missing")
		}
	})
}

func TestCheckEventLogLookupV5BigPostingAbortsMidChunkOnCancel(t *testing.T) {
	dir := t.TempDir()
	// 10,000 rows sharing one frequent address + topic0 spans 3 big-posting chunks
	// (eventLogLookupV5BigChunkRows == 4096) in both address and unified topic lookups.
	const totalRows = eventLogLookupV5BigChunkRows*2 + 1808
	rows := make([]EventLog, 0, totalRows)
	hotAddr := common.BytesToAddress(eventLogTestAddress(0xbe))
	hotTopic := common.Hash{0xef, 0x01}
	for i := 0; i < totalRows; i++ {
		blk := uint64(i/8) + 1
		txIdx := uint64(i % 8)
		var txHash, blkHash common.Hash
		txHash[31] = byte(i)
		txHash[30] = byte(i >> 8)
		blkHash[31] = byte(blk)
		blkHash[30] = byte(blk >> 8)
		rows = append(rows, eventLogV3TestRow(blk, txIdx, 0, hotAddr, txHash, blkHash, hotTopic, []byte{byte(i)}))
	}
	toBlock := uint64((totalRows-1)/8) + 1
	evRef, _, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, toBlock, 1)
	if err != nil {
		t.Fatalf("build multi-chunk V8 segment: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var chunksVisited atomic.Int64
	prevHook := testOnEventLogLookupV5BigChunkHook
	testOnEventLogLookupV5BigChunkHook = func(chunkIdx uint64) {
		if chunksVisited.Add(1) == 1 {
			cancel()
		}
	}
	defer func() { testOnEventLogLookupV5BigChunkHook = prevHook }()

	err = CheckEventLogSegmentContext(ctx, dir, evRef)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckEventLogSegmentContext big-posting cancel err = %v, want context.Canceled", err)
	}
	if got := chunksVisited.Load(); got != 1 {
		t.Fatalf("big-posting verifier visited %d chunks after canceling on chunk 0, want 1", got)
	}
}

func TestVerifyEventLogIndexContextAbortsDuringDictionaryAndCompare(t *testing.T) {
	dir := t.TempDir()
	evRef, idxRef := buildMultiRowV8PrewarmFixture(t, dir, 64)

	// 1. Canceling right before final index comparison aborts cleanly with context.Canceled.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prevHook := testBeforeEventLogIndexCompareHook
	testBeforeEventLogIndexCompareHook = func() {
		cancel()
	}
	defer func() { testBeforeEventLogIndexCompareHook = prevHook }()

	if err := verifyEventLogIndexSegmentAgainstEventLogsContext(ctx, dir, idxRef, []SegmentRef{evRef}); !errors.Is(err, context.Canceled) {
		t.Fatalf("verifyEventLogIndexSegmentAgainstEventLogsContext compare cancel err = %v, want context.Canceled", err)
	}

	// 2. Dictionary reread & posting-map comparison respect already-canceled contexts immediately.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	seg, err := OpenEventLogSegment(dir, evRef)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()
	if _, err := readEventLogV3LookupKeysContext(canceledCtx, seg.file, seg.v3.header.addressIndexOffset, seg.v3.header.addressIndexLength, seg.size, eventLogAddressLookupKeySize); !errors.Is(err, context.Canceled) {
		t.Fatalf("readEventLogV3LookupKeysContext canceled err = %v, want context.Canceled", err)
	}
	if _, err := readEventLogV3LookupKeysContext(canceledCtx, seg.file, seg.v3.header.topicIndexOffset, seg.v3.header.topicIndexLength, seg.size, eventLogTopicLookupKeySize); !errors.Is(err, context.Canceled) {
		t.Fatalf("readEventLogV3LookupKeysContext(topic) canceled err = %v, want context.Canceled", err)
	}
	if err := compareEventLogLookupIndexMapsContext(canceledCtx, idxRef, "address", map[string][]uint64{"a": {1}}, map[string][]uint64{"a": {1}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("compareEventLogLookupIndexMapsContext canceled err = %v, want context.Canceled", err)
	}
}

func TestPhase2BackfillRejectsChangedCompanionWithSameIndex(t *testing.T) {
	dir := t.TempDir()
	rows := make([]EventLog, 0, 32)
	addr := common.BytesToAddress(eventLogTestAddress(0xc5))
	topic := common.Hash{0xc6}
	for i := 0; i < 32; i++ {
		blk := uint64(i/2) + 1
		txIdx := uint64(i % 2)
		var txHash, blkHash common.Hash
		txHash[31] = byte(i + 1)
		blkHash[31] = byte(blk)
		rows = append(rows, eventLogV3TestRow(blk, txIdx, 0, addr, txHash, blkHash, topic, []byte{byte(i)}))
	}

	// Build V7 source evA + V3 index idxRef, then build V8 source evB for the
	// exact same [1, 16] block range (same idxRef, different companion file evB!).
	evA, idxRef, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 16, 1)
	if err != nil {
		t.Fatalf("build V7 source A: %v", err)
	}
	evB, idxRefB, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 16, 1)
	if err != nil {
		t.Fatalf("build V8 source B: %v", err)
	}
	if idxRef != idxRefB {
		t.Fatalf("expected identical content-addressed V3 index ref: A=%+v B=%+v", idxRef, idxRefB)
	}
	if evA.Path == evB.Path {
		t.Fatalf("expected distinct companion segment paths for V7 vs V8: %q", evA.Path)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{evA, idxRef})); err != nil {
		t.Fatal(err)
	}

	inVerify := make(chan struct{})
	releaseVerify := make(chan struct{})
	var pauseOnce sync.Once
	prevHook := testOnEventLogV3CheckRowHook
	testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
		if pass == 1 && row == 0 {
			pauseOnce.Do(func() {
				close(inVerify)
				<-releaseVerify
			})
		}
	}
	defer func() { testOnEventLogV3CheckRowHook = prevHook }()

	cache := NewChainFreezerVerificationCache(dir)
	mgr, err := OpenManagerWithChainVerificationCache(dir, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	stop := mgr.StartEventLogVerificationPrewarm(context.Background())
	<-inVerify

	// Replace companion evA -> evB in manifest while keeping the EXACT SAME idxRef
	// and leaving evA on disk WITHOUT calling pruneEventLogSourceRecords, so ONLY
	// Phase-2's companion-list equality check inside canAdmit catches the replacement!
	nextManifest := NewManifest(0, 0, []SegmentRef{evB, idxRef})
	nextManifest.Generation = 2
	nextManifest.Retired = []SegmentRef{evA}
	if err := PublishManifest(dir, nextManifest); err != nil {
		close(releaseVerify)
		stop()
		t.Fatal(err)
	}
	close(releaseVerify)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mgr.prewarmMu.Lock()
		done := mgr.prewarmDone == nil
		mgr.prewarmMu.Unlock()
		if done {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	stop()

	// Replaced (idxRef, [evA]) MUST NOT be admitted to memory or persistent cache!
	if stats := cache.Stats(); stats.EventEntries != 0 {
		t.Fatalf("stale companion (idxRef, evA) admitted despite replacement by evB: stats=%+v", stats)
	}
	cache.mu.Lock()
	memVerified := len(cache.eventVerified)
	cache.mu.Unlock()
	if memVerified != 0 {
		t.Fatalf("stale companion (idxRef, evA) admitted %d memory entries, want 0", memVerified)
	}
}

type cancelAfterNReadsReaderAt struct {
	data      []byte
	cancelAt  int
	reads     int
	cancelCtx context.CancelFunc
}

func (r *cancelAfterNReadsReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.reads++
	if r.reads == r.cancelAt && r.cancelCtx != nil {
		r.cancelCtx()
	}
	if off < 0 || int(off) >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func TestReadEventLogLookupPostingsContextAbortsOnCancel(t *testing.T) {
	const count = 2048
	buf := make([]byte, 64+count*8)
	for i := uint64(0); i < count; i++ {
		binary.BigEndian.PutUint64(buf[64+i*8:], i)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &cancelAfterNReadsReaderAt{data: buf, cancelAt: 10, cancelCtx: cancel}
	_, err := readEventLogLookupPostingsContext(ctx, r, 0, uint64(len(buf)), uint64(len(buf)), 64, 64, count)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("readEventLogLookupPostingsContext err = %v, want context.Canceled", err)
	}
	if r.reads >= count {
		t.Fatalf("expected early abort on cancel, read all %d postings", r.reads)
	}
}
