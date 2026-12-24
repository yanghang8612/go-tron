package snapshots

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
)

func buildVerificationCacheTestPair(t *testing.T, dir string, idx uint64) (SegmentRef, SegmentRef) {
	t.Helper()
	from := idx*10 + 1
	to := from + 9
	row := eventLogV3TestRow(
		from,
		0,
		0,
		common.BytesToAddress(eventLogTestAddress(byte(0x20+idx))),
		common.Hash{byte(0x40 + idx)},
		common.Hash{byte(0x60 + idx)},
		common.Hash{byte(0x80 + idx)},
		[]byte{byte(idx + 1)},
	)
	evRef, err := BuildEventLogV8SegmentFromReader(
		eventLogRowsReader{rows: []EventLog{row}},
		dir,
		fmt.Sprintf("log/nonblock-%d.seg", idx),
		from,
		to,
	)
	if err != nil {
		t.Fatalf("build V8 segment %d: %v", idx, err)
	}
	idxRef, err := BuildEventLogIndexSegmentFromEventLogSegments(
		dir,
		[]SegmentRef{evRef},
		fmt.Sprintf("log/nonblock-%d.idx", idx),
	)
	if err != nil {
		t.Fatalf("build event-log index %d: %v", idx, err)
	}
	return evRef, idxRef
}

func TestPersistPendingAdvisoryDoesNotBlockConcurrentReadersAndPreservesDirtyGen(t *testing.T) {
	dir := t.TempDir()
	ev0, idx0 := buildVerificationCacheTestPair(t, dir, 0)
	ev1, idx1 := buildVerificationCacheTestPair(t, dir, 1)
	ev2, idx2 := buildVerificationCacheTestPair(t, dir, 2)
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ev0, idx0, ev1, idx1, ev2, idx2})); err != nil {
		t.Fatal(err)
	}

	cache := NewChainFreezerVerificationCache(dir)
	// Seed pair 0 into memory + persistent, and pair 1 into dirty state.
	if _, route, err := cache.verifyEventLogIndexForView(dir, idx0, []SegmentRef{ev0}, false); err != nil || route != chainFreezerVerificationFull {
		t.Fatalf("seed pair 0: route=%v err=%v", route, err)
	}
	if err := cache.Flush(); err != nil {
		t.Fatalf("flush pair 0: %v", err)
	}
	if _, route, err := cache.verifyEventLogIndexForView(dir, idx1, []SegmentRef{ev1}, false); err != nil || route != chainFreezerVerificationFull {
		t.Fatalf("seed pair 1: route=%v err=%v", route, err)
	}

	enteredPersist := make(chan struct{})
	releasePersist := make(chan struct{})
	var pauseOnce sync.Once
	var persistCalls atomic.Int32
	prevHook := testBeforeVerificationCachePersistWriteHook
	testBeforeVerificationCachePersistWriteHook = func() {
		persistCalls.Add(1)
		pauseOnce.Do(func() {
			close(enteredPersist)
			<-releasePersist
		})
	}
	defer func() { testBeforeVerificationCachePersistWriteHook = prevHook }()

	// Launch persistPendingAdvisory in background and wait until it is inside disk I/O.
	persistDone := make(chan struct{})
	go func() {
		defer close(persistDone)
		cache.persistPendingAdvisory()
	}()
	<-enteredPersist

	// 1. Concurrent memory-hit reader MUST NOT block behind persistPendingAdvisory disk I/O!
	readerDone := make(chan error, 1)
	go func() {
		for i := 0; i < 8; i++ {
			_, route, err := cache.verifyEventLogIndexForView(dir, idx0, []SegmentRef{ev0}, true)
			if err != nil {
				readerDone <- err
				return
			}
			if route != chainFreezerVerificationMemory {
				readerDone <- fmt.Errorf("expected memory hit, got route=%v", route)
				return
			}
		}
		readerDone <- nil
	}()
	select {
	case err := <-readerDone:
		if err != nil {
			close(releasePersist)
			<-persistDone
			t.Fatalf("concurrent reader failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releasePersist)
		<-persistDone
		t.Fatal("concurrent verifyEventLogIndexForView blocked behind persistPendingAdvisory disk I/O")
	}

	// 2. A second concurrent persistPendingAdvisory MUST skip immediately via TryLock.
	secondPersistDone := make(chan struct{})
	go func() {
		defer close(secondPersistDone)
		cache.persistPendingAdvisory()
	}()
	select {
	case <-secondPersistDone:
	case <-time.After(2 * time.Second):
		close(releasePersist)
		<-persistDone
		t.Fatal("second persistPendingAdvisory blocked behind in-flight disk I/O")
	}

	// 3. A concurrent full verify mutating eventPersistent + dirtyGen while
	//    disk I/O is paused MUST NOT block and MUST NOT lose its dirty update!
	writerDone := make(chan error, 1)
	go func() {
		_, route, err := cache.verifyEventLogIndexForView(dir, idx2, []SegmentRef{ev2}, false)
		if err != nil {
			writerDone <- err
			return
		}
		if route != chainFreezerVerificationFull {
			writerDone <- fmt.Errorf("pair 2 route=%v, want full", route)
			return
		}
		writerDone <- nil
	}()
	select {
	case err := <-writerDone:
		if err != nil {
			close(releasePersist)
			<-persistDone
			t.Fatalf("concurrent full verify failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releasePersist)
		<-persistDone
		t.Fatal("concurrent full verify blocked behind persistPendingAdvisory disk I/O")
	}

	// Unblock disk I/O and wait for advisory persist to finish.
	close(releasePersist)
	<-persistDone

	// Flush guarantees full durability; verify all 3 entries survived cleanly on disk.
	if err := cache.Flush(); err != nil {
		t.Fatalf("final Flush: %v", err)
	}
	if persistCalls.Load() < 2 {
		t.Fatalf("expected at least 2 persist writes (original snapshot + post-mutation dirtyGen catch-up), got %d", persistCalls.Load())
	}

	reloaded := NewChainFreezerVerificationCache(dir)
	if err := reloaded.LoadError(); err != nil {
		t.Fatalf("reload verification cache: %v", err)
	}
	if stats := reloaded.Stats(); stats.EventEntries != 3 {
		t.Fatalf("reloaded EventEntries = %d, want 3 (all concurrent mutations durable)", stats.EventEntries)
	}
	for i, pair := range [][2]SegmentRef{{ev0, idx0}, {ev1, idx1}, {ev2, idx2}} {
		if _, route, err := reloaded.verifyEventLogIndexForView(dir, pair[1], []SegmentRef{pair[0]}, false); err != nil || route != chainFreezerVerificationPersistent {
			t.Fatalf("reloaded pair %d: route=%v err=%v, want persistent hit", i, route, err)
		}
	}

	// No leftover temporary files after atomic rename.
	matches, err := filepath.Glob(filepath.Join(dir, ".chain-freezer-verification-*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("leftover verification cache temp files: %v", matches)
	}
}

func TestVerificationCacheConcurrentPersistRecordFlushAndVerifyRace(t *testing.T) {
	dir := t.TempDir()
	type pair struct {
		ev  SegmentRef
		idx SegmentRef
	}
	pairs := make([]pair, 6)
	var manifestRefs []SegmentRef
	for i := range pairs {
		ev, idx := buildVerificationCacheTestPair(t, dir, uint64(i))
		pairs[i] = pair{ev: ev, idx: idx}
		manifestRefs = append(manifestRefs, ev, idx)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, manifestRefs)); err != nil {
		t.Fatal(err)
	}

	cache := NewChainFreezerVerificationCache(dir)
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 12; iter++ {
				p := pairs[(worker+iter)%len(pairs)]
				switch (worker*2 + iter) % 5 {
				case 0:
					if _, _, err := cache.verifyEventLogIndexForView(dir, p.idx, []SegmentRef{p.ev}, false); err != nil {
						errCh <- err
						return
					}
					cache.persistPendingAdvisory()
				case 1:
					if err := cache.recordTrustedEventLogs(dir, p.idx, []SegmentRef{p.ev}); err != nil {
						errCh <- err
						return
					}
				case 2:
					if err := cache.Flush(); err != nil {
						errCh <- err
						return
					}
				case 3:
					cache.flushPendingAdvisory()
				case 4:
					_ = cache.Stats()
					_ = cache.needsEventLogBackfill(dir, p.idx, []SegmentRef{p.ev})
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent cache op failed: %v", err)
	}

	if err := cache.Flush(); err != nil {
		t.Fatalf("final Flush: %v", err)
	}
	reloaded := NewChainFreezerVerificationCache(dir)
	if err := reloaded.LoadError(); err != nil {
		t.Fatalf("reload after race test: %v", err)
	}
	if stats := reloaded.Stats(); stats.EventEntries != uint64(len(pairs)) {
		t.Fatalf("reloaded EventEntries = %d, want %d", stats.EventEntries, len(pairs))
	}
	if _, err := os.Stat(filepath.Join(dir, chainFreezerVerificationCacheFile)); err != nil {
		t.Fatalf("cache file missing after Flush: %v", err)
	}
}

func TestPruneEventLogSourceRecordsLockOrderAndConcurrency(t *testing.T) {
	dir := t.TempDir()
	ev0, idx0 := buildVerificationCacheTestPair(t, dir, 0)
	ev1, idx1 := buildVerificationCacheTestPair(t, dir, 1)
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ev0, idx0, ev1, idx1})); err != nil {
		t.Fatal(err)
	}

	cache := NewChainFreezerVerificationCache(dir)
	if _, _, err := cache.verifyEventLogIndexForView(dir, idx0, []SegmentRef{ev0}, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cache.verifyEventLogIndexForView(dir, idx1, []SegmentRef{ev1}, false); err != nil {
		t.Fatal(err)
	}

	// Verify pruneEventLogSourceRecords follows persistMu -> mu ordering by
	// serializing cleanly behind an in-flight persistPendingAdvisory write.
	enteredPersist := make(chan struct{})
	releasePersist := make(chan struct{})
	var pauseOnce sync.Once
	prevHook := testBeforeVerificationCachePersistWriteHook
	testBeforeVerificationCachePersistWriteHook = func() {
		pauseOnce.Do(func() {
			close(enteredPersist)
			<-releasePersist
		})
	}
	defer func() { testBeforeVerificationCachePersistWriteHook = prevHook }()

	persistDone := make(chan struct{})
	go func() {
		defer close(persistDone)
		cache.persistPendingAdvisory()
	}()
	<-enteredPersist

	pruneDone := make(chan struct{})
	go func() {
		defer close(pruneDone)
		cache.pruneEventLogSourceRecords([]SegmentRef{ev0})
	}()

	// While persistMu is held by persistPendingAdvisory, pruneEventLogSourceRecords
	// must serialize on persistMu rather than bypassing persistMu to mutate eventPersistent.
	select {
	case <-pruneDone:
		close(releasePersist)
		<-persistDone
		t.Fatal("pruneEventLogSourceRecords bypassed persistMu while persistPendingAdvisory was in flight")
	case <-time.After(30 * time.Millisecond):
	}

	// Concurrent read still succeeds without blocking while both wait/write.
	if _, route, err := cache.verifyEventLogIndexForView(dir, idx1, []SegmentRef{ev1}, true); err != nil || route != chainFreezerVerificationMemory {
		close(releasePersist)
		<-persistDone
		<-pruneDone
		t.Fatalf("concurrent reader blocked or missed: route=%v err=%v", route, err)
	}

	close(releasePersist)
	<-persistDone
	<-pruneDone

	if stats := cache.Stats(); stats.EventEntries != 1 {
		t.Fatalf("after pruneEventLogSourceRecords EventEntries = %d, want 1", stats.EventEntries)
	}
	if err := cache.Flush(); err != nil {
		t.Fatalf("Flush after prune: %v", err)
	}
	reloaded := NewChainFreezerVerificationCache(dir)
	if stats := reloaded.Stats(); stats.EventEntries != 1 {
		t.Fatalf("reloaded EventEntries = %d, want 1", stats.EventEntries)
	}

	// Concurrent stress across pruneEventLogSourceRecords, pruneEventLogIndexRecords,
	// recordTrustedEventLogs, persistPendingAdvisory, Flush, and verifyEventLogIndexForView.
	testBeforeVerificationCachePersistWriteHook = nil
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				switch (worker + i) % 6 {
				case 0:
					cache.pruneEventLogSourceRecords([]SegmentRef{ev0})
				case 1:
					cache.pruneEventLogIndexRecords([]SegmentRef{idx0})
				case 2:
					if err := cache.recordTrustedEventLogs(dir, idx0, []SegmentRef{ev0}); err != nil {
						errCh <- err
						return
					}
				case 3:
					cache.persistPendingAdvisory()
				case 4:
					if err := cache.Flush(); err != nil {
						errCh <- err
						return
					}
				case 5:
					if _, _, err := cache.verifyEventLogIndexForView(dir, idx1, []SegmentRef{ev1}, true); err != nil {
						errCh <- err
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent prune/persist/verify failed: %v", err)
	}
}

func TestForegroundVerifyFlightRetiredMidFlightNotAdmitted(t *testing.T) {
	dir := t.TempDir()
	evRef, idxRef := buildVerificationCacheTestPair(t, dir, 0)
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{evRef, idxRef})); err != nil {
		t.Fatal(err)
	}

	cache := NewChainFreezerVerificationCache(dir)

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

	// Foreground verifyEventLogIndexForView(..., false) — NOT pinned!
	verifyDone := make(chan error, 1)
	go func() {
		_, _, err := cache.verifyEventLogIndexForView(dir, idxRef, []SegmentRef{evRef}, false)
		verifyDone <- err
	}()

	<-inVerify
	// Retire index path while the foreground uncached verification flight is in progress.
	cache.pruneEventLogIndexRecords([]SegmentRef{idxRef})
	close(releaseVerify)

	if err := <-verifyDone; err != nil {
		t.Fatalf("foreground verify failed unexpectedly: %v", err)
	}
	// flight.retired MUST unconditionally veto admission into memory & persistent cache!
	if stats := cache.Stats(); stats.EventEntries != 0 || stats.EventFullVerified != 0 {
		t.Fatalf("retired foreground flight admitted into persistent cache: stats=%+v", stats)
	}
	cache.mu.Lock()
	memVerified := len(cache.eventVerified)
	stillPruned := cache.prunedIndexPaths.contains(idxRef.Path)
	cache.mu.Unlock()
	if memVerified != 0 {
		t.Fatalf("retired foreground flight admitted %d memory entries, want 0", memVerified)
	}
	if !stillPruned {
		t.Fatal("retired foreground flight cleared pruned index tombstone")
	}
	if err := cache.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	reloaded := NewChainFreezerVerificationCache(dir)
	if stats := reloaded.Stats(); stats.EventEntries != 0 {
		t.Fatalf("retired foreground flight persisted %d entries to sidecar, want 0", stats.EventEntries)
	}

	// Also verify unpinned Manager query on a stale manifest snapshot does NOT
	// resurrect a pair already retired in the current manifest before flight start.
	mgr, err := OpenManagerWithChainVerificationCache(dir, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	staleManifest := mgr.Manifest()
	retiredManifest := NewManifest(0, 0, nil)
	retiredManifest.Generation = staleManifest.Generation + 1
	retiredManifest.Retired = []SegmentRef{evRef, idxRef}
	if err := PublishManifest(dir, retiredManifest); err != nil {
		t.Fatal(err)
	}
	if err := mgr.verifyEventLogIndexForCurrentView(idxRef, []SegmentRef{evRef}); err != nil {
		t.Fatalf("verifyEventLogIndexForCurrentView on stale manifest: %v", err)
	}
	if stats := cache.Stats(); stats.EventEntries != 0 {
		t.Fatalf("stale unpinned Manager query resurrected retired entry: stats=%+v", stats)
	}
	cache.mu.Lock()
	memAfterStale := len(cache.eventVerified)
	cache.mu.Unlock()
	if memAfterStale != 0 {
		t.Fatalf("stale unpinned Manager query resurrected %d memory entries, want 0", memAfterStale)
	}
}

func TestMemoryOnlyEventVerifiedPrunedByIndexAndSourcePrune(t *testing.T) {
	runCase := func(t *testing.T, pruneBySource bool) {
		t.Helper()
		dir := t.TempDir()
		evRef, idxRef := buildVerificationCacheTestPair(t, dir, 0)
		if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{evRef, idxRef})); err != nil {
			t.Fatal(err)
		}

		// Force advisory persistence failure so recordTrustedEventLogs leaves a
		// memory-only entry in eventVerified (absent from eventPersistent).
		prevLimit := chainFreezerVerificationCacheByteLimit
		chainFreezerVerificationCacheByteLimit = 64
		t.Cleanup(func() { chainFreezerVerificationCacheByteLimit = prevLimit })

		cache := NewChainFreezerVerificationCache(dir)
		if err := cache.recordTrustedEventLogs(dir, idxRef, []SegmentRef{evRef}); err != nil {
			t.Fatalf("recordTrustedEventLogs: %v", err)
		}
		chainFreezerVerificationCacheByteLimit = prevLimit

		if stats := cache.Stats(); stats.EventEntries != 0 {
			t.Fatalf("precondition failed: expected 0 persistent entries, got %d", stats.EventEntries)
		}
		cache.mu.Lock()
		beforeMem := len(cache.eventVerified)
		cache.mu.Unlock()
		if beforeMem != 1 {
			t.Fatalf("precondition failed: expected 1 memory-only eventVerified entry, got %d", beforeMem)
		}

		if pruneBySource {
			cache.pruneEventLogSourceRecords([]SegmentRef{evRef})
		} else {
			cache.pruneEventLogIndexRecords([]SegmentRef{idxRef})
		}

		cache.mu.Lock()
		afterMem := len(cache.eventVerified)
		cache.mu.Unlock()
		if afterMem != 0 {
			t.Fatalf("memory-only eventVerified entry escaped prune (pruneBySource=%t): len=%d", pruneBySource, afterMem)
		}
		// Subsequent pinned verify must also not re-admit the pruned pair.
		if _, _, err := cache.verifyEventLogIndexContextWithOpts(context.Background(), dir, idxRef, []SegmentRef{evRef}, true); err != nil {
			t.Fatalf("pinned verify after prune: %v", err)
		}
		cache.mu.Lock()
		afterPinnedMem := len(cache.eventVerified)
		cache.mu.Unlock()
		if afterPinnedMem != 0 || cache.Stats().EventEntries != 0 {
			t.Fatalf("pruned memory-only entry was resurrected by pinned read: mem=%d persistent=%d", afterPinnedMem, cache.Stats().EventEntries)
		}
	}

	t.Run("prune_event_log_index_records", func(t *testing.T) {
		runCase(t, false)
	})
	t.Run("prune_event_log_source_records", func(t *testing.T) {
		runCase(t, true)
	})
}
