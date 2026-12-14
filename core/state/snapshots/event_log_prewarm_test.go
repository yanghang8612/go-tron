package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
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
	// persistent proof so prewarm must skip it cleanly.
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
	// Wait for prewarm to populate pairs[2] into memory.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if restartedCache.Stats().EventPersistentHits >= 2 {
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
	if afterStats.EventFullVerified != 0 {
		t.Fatalf("prewarm ran full verify on non-persistent pairs[1]: EventFullVerified=%d", afterStats.EventFullVerified)
	}

	// Subsequent RPC query on pairs[2] must hit memory immediately.
	if _, route, err := restartedCache.verifyEventLogIndex(dir, pairs[2].idx, []SegmentRef{pairs[2].ev}); err != nil || route != chainFreezerVerificationMemory {
		t.Fatalf("post-prewarm verify pairs[2]: route=%v err=%v", route, err)
	}
	// pairs[1] still verifies cleanly on demand via full verification.
	if _, route, err := restartedCache.verifyEventLogIndex(dir, pairs[1].idx, []SegmentRef{pairs[1].ev}); err != nil || route != chainFreezerVerificationFull {
		t.Fatalf("on-demand verify pairs[1]: route=%v err=%v", route, err)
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
