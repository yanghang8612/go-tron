package snapshots

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// STORAGE-01: compressedBlockReader.decodeBlock must not corrupt the retained
// MRU tail cache entry in-place when decoding fails or decoded length mismatches.
func TestStorage01_CompressedBlockDecodeErrorPreservesTailCache(t *testing.T) {
	t.Run("corrupted_block_decode_error", func(t *testing.T) {
		dir := t.TempDir()
		recs := make([][]byte, 4)
		for i := range recs {
			recs[i] = bytes.Repeat([]byte{byte(0x10 + i*0x21)}, 512)
		}
		path, offs := writeCompressedBlockRecords(t, dir, 1, recs)

		r, err := openCompressedBlockReaderWithCacheLimit(path, 2)
		if err != nil {
			t.Fatalf("openCompressedBlockReaderWithCacheLimit: %v", err)
		}
		defer r.Close()

		// Fill MRU cache to cacheLimit=2: block 1 at front, block 0 at tail.
		b0, _, err := r.BlockAt(offs[0].off)
		if err != nil || !bytes.Equal(b0, recs[0]) {
			t.Fatalf("BlockAt(0): err=%v match=%v", err, bytes.Equal(b0, recs[0]))
		}
		b1, _, err := r.BlockAt(offs[1].off)
		if err != nil || !bytes.Equal(b1, recs[1]) {
			t.Fatalf("BlockAt(1): err=%v match=%v", err, bytes.Equal(b1, recs[1]))
		}

		// Corrupt block 2's compressed bytes on disk so decoding fails.
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		corruptStart := int(r.dataOff + r.table[2].compressedStart)
		corruptEnd := corruptStart + int(r.table[2].compressedLen)
		for i := corruptStart; i < corruptEnd; i++ {
			raw[i] ^= 0xff
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}

		if _, _, err := r.BlockAt(offs[2].off); err == nil {
			t.Fatal("expected corrupted block 2 decode to fail")
		}

		// Former tail entry (block 0) and front entry (block 1) must return exact original bytes.
		got0, _, err := r.BlockAt(offs[0].off)
		if err != nil {
			t.Fatalf("re-read BlockAt(0) after error: %v", err)
		}
		if !bytes.Equal(got0, recs[0]) {
			t.Fatalf("former tail block 0 corrupted after failed block 2 decode")
		}
		got1, _, err := r.BlockAt(offs[1].off)
		if err != nil {
			t.Fatalf("re-read BlockAt(1) after error: %v", err)
		}
		if !bytes.Equal(got1, recs[1]) {
			t.Fatalf("MRU head block 1 corrupted after failed block 2 decode")
		}
	})

	t.Run("length_mismatch_error", func(t *testing.T) {
		dir := t.TempDir()
		recs := make([][]byte, 4)
		for i := range recs {
			recs[i] = bytes.Repeat([]byte{byte(0x40 + i*0x13)}, 512)
		}
		path, offs := writeCompressedBlockRecords(t, dir, 1, recs)

		r, err := openCompressedBlockReaderWithCacheLimit(path, 2)
		if err != nil {
			t.Fatalf("openCompressedBlockReaderWithCacheLimit: %v", err)
		}
		defer r.Close()

		// Fill MRU cache to cacheLimit=2: block 1 at front, block 0 at tail.
		if _, _, err := r.BlockAt(offs[0].off); err != nil {
			t.Fatalf("BlockAt(0): %v", err)
		}
		if _, _, err := r.BlockAt(offs[1].off); err != nil {
			t.Fatalf("BlockAt(1): %v", err)
		}

		// Decode valid compressed bytes for block 2 with a mismatched expectedLen
		// that still fits in block 0's cached slice capacity so DecodeAll writes
		// block 2's full payload into the recycled buffer before the length check fails.
		r.mu.Lock()
		comp2, expectedLen2, err := r.readCompressedBlock(2)
		if err != nil {
			r.mu.Unlock()
			t.Fatalf("readCompressedBlock(2): %v", err)
		}
		if _, err := r.decodeBlock(2, comp2, expectedLen2-1); err == nil {
			r.mu.Unlock()
			t.Fatal("expected length-mismatch decodeBlock error")
		}
		r.mu.Unlock()

		// Re-reading former tail block 0 must return exact original block 0 bytes (never block 2 bytes).
		got0, _, err := r.BlockAt(offs[0].off)
		if err != nil {
			t.Fatalf("re-read BlockAt(0) after length mismatch: %v", err)
		}
		if !bytes.Equal(got0, recs[0]) {
			t.Fatalf("former tail block 0 overwritten with wrong bytes: got[0]=%#x want[0]=%#x", got0[0], recs[0][0])
		}
	})
}

// STORAGE-11: unsynchronized binding.ready race in deleteObsoleteHistoryCompactionFiles
// plus missing evictImmutableReadCachesForPath before os.Remove across all 3 cleanup paths.
func TestStorage11_CleanupRaceAndImmutableCacheEviction(t *testing.T) {
	t.Run("binding_ready_race", func(t *testing.T) {
		dir := t.TempDir()
		abs, err := filepath.Abs(dir)
		if err != nil {
			t.Fatal(err)
		}
		key := filepath.Clean(abs)
		binding := &historyStagingRetentionBinding{ready: false}
		historyStagingRetention.Store(key, binding)
		t.Cleanup(func() { historyStagingRetention.Delete(key) })

		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					binding.mu.Lock()
					binding.ready = !binding.ready
					binding.mu.Unlock()
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = deleteObsoleteHistoryCompactionFiles(dir, nil, nil)
			}
		}()
		time.Sleep(15 * time.Millisecond)
		close(stop)
		wg.Wait()
	})

	t.Run("history_compaction_cleanup_evicts_cached_readers", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x31)
		refs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		var histRef, accRef SegmentRef
		var companions []SegmentRef
		for _, r := range refs {
			switch r.Kind {
			case SegmentHistory:
				histRef = r
			case SegmentAccessor:
				accRef = r
				companions = append(companions, r)
			default:
				companions = append(companions, r)
			}
		}
		if histRef.Path == "" || accRef.Path == "" {
			t.Fatalf("missing history/accessor refs: %+v", refs)
		}
		cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer cache.Close()

		ctx := context.Background()
		segR, _, _, err := cache.acquireHistorySegmentReader(ctx, dir, histRef)
		if err != nil {
			t.Fatalf("acquireSegmentReader: %v", err)
		}
		_ = segR.Close()
		accR, _, _, err := cache.acquireAccessorReader(ctx, dir, accRef)
		if err != nil {
			t.Fatalf("acquireAccessorReader: %v", err)
		}
		_ = accR.Close()
		if st := cache.Stats(); st.SegmentOpenFDs != 1 || st.AccessorOpenFDs != 1 {
			t.Fatalf("expected 1 cached segment and 1 cached accessor, got %+v", st)
		}

		cand := []historyCompactionCandidate{{history: histRef, companions: companions}}
		if err := deleteObsoleteHistoryCompactionFiles(dir, cand, nil); err != nil {
			t.Fatalf("deleteObsoleteHistoryCompactionFiles: %v", err)
		}
		if st := cache.Stats(); st.SegmentOpenFDs != 0 || st.AccessorOpenFDs != 0 {
			t.Fatalf("expected cached history/accessor FDs evicted before unlink, got %+v", st)
		}
		if _, err := os.Stat(filepath.Join(dir, histRef.Path)); !os.IsNotExist(err) {
			t.Fatalf("expected obsolete history segment removed, err=%v", err)
		}
	})

	t.Run("event_log_compaction_cleanup_evicts_cached_readers", func(t *testing.T) {
		dir := t.TempDir()
		ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{}, dir, "event-logs/old-1-10.evlog", 1, 10)
		if err != nil {
			t.Fatalf("BuildEventLogV5SegmentFromReader: %v", err)
		}
		if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
			t.Fatalf("PublishManifest: %v", err)
		}
		cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer cache.Close()

		_, rel, err := cache.acquireEventLogSegment(dir, ref)
		if err != nil {
			t.Fatalf("acquireEventLogSegment: %v", err)
		}
		if err := rel(); err != nil {
			t.Fatalf("release event log: %v", err)
		}
		if st := cache.Stats(); st.EventLogOpenFDs != 1 {
			t.Fatalf("expected 1 cached event log FD, got %+v", st)
		}

		deleted, err := deleteObsoleteEventLogCompactionFiles(dir, []SegmentRef{ref}, nil, nil)
		if err != nil {
			t.Fatalf("deleteObsoleteEventLogCompactionFiles: %v", err)
		}
		if _, ok := deleted[ref.Path]; !ok {
			t.Fatalf("expected %q in deleted map: %+v", ref.Path, deleted)
		}
		if st := cache.Stats(); st.EventLogOpenFDs != 0 {
			t.Fatalf("expected cached event log FD evicted before unlink, got %+v", st)
		}
		if _, err := os.Stat(filepath.Join(dir, ref.Path)); !os.IsNotExist(err) {
			t.Fatalf("expected obsolete event log segment removed, err=%v", err)
		}
	})

	t.Run("retired_routing_prune_evicts_cached_readers", func(t *testing.T) {
		dir, _, old := retiredRoutingFixture(t)
		cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer cache.Close()

		lookup, err := cache.acquireAccountRouting(context.Background(), dir, old)
		if err != nil {
			t.Fatalf("acquireAccountRouting: %v", err)
		}
		_ = lookup.Close()
		if st := cache.Stats(); st.AccountOpenFDs != 1 {
			t.Fatalf("expected 1 cached account routing FD, got %+v", st)
		}

		res, err := pruneRetiredHistoryRoutingContext(context.Background(), dir, retiredMetadataSweepCursor{})
		if err != nil || res.FilesDeleted != 1 {
			t.Fatalf("pruneRetiredHistoryRoutingContext: res=%+v err=%v", res, err)
		}
		if st := cache.Stats(); st.AccountOpenFDs != 0 {
			t.Fatalf("expected cached retired routing FD evicted before unlink, got %+v", st)
		}
		if _, err := os.Stat(filepath.Join(dir, old.Path)); !os.IsNotExist(err) {
			t.Fatalf("expected retired routing file removed, err=%v", err)
		}
	})
}

// STORAGE-12: concurrent Aggregator.Integrate / integrateWithManifest,
// UpdateHotPruneProgress, and EnsureProductionManifestChainIdentity must
// serialize read-modify-publish under manifestPublicationMu without lost updates.
func TestStorage12_ConcurrentManifestPublicationsPreserveProgressIdentityAndSegments(t *testing.T) {
	dir := t.TempDir()
	owner := coldBuilderOwner(0x52)

	// Build 6 disjoint history segment trios ahead of time so concurrent
	// integrations race purely on manifest publication.
	const numSegs = 6
	segTrios := make([][]SegmentRef, numSegs)
	expectedPaths := make(map[string]struct{}, numSegs*3)
	for i := 0; i < numSegs; i++ {
		tx := uint64(i + 1)
		refs := writeStorageRoutingTestSegment(t, dir, tx, tx, storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), fmt.Sprintf("val-%d", tx)))
		segTrios[i] = refs
		for _, ref := range refs {
			expectedPaths[ref.Path] = struct{}{}
		}
	}

	// Publish initial manifest with segment 0 and Chain == nil.
	initial := NewManifest(1, 1, segTrios[0])
	if err := PublishManifest(dir, initial); err != nil {
		t.Fatalf("PublishManifest(initial): %v", err)
	}
	staleSnapshot, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest(initial): %v", err)
	}

	identity := ChainIdentity{
		ChainID:        1,
		NetworkID:      1,
		GenesisHash:    (common.Hash{0xaa, 0xbb}).Hex(),
		ForkConfigHash: checksumBytes([]byte("test-fork-config")),
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	stopReaders := make(chan struct{})

	// Concurrent manifest reader asserting monotonic Generation.
	wg.Add(1)
	go func() {
		defer wg.Done()
		var lastGen uint64
		for {
			select {
			case <-stopReaders:
				return
			default:
				m, err := LoadProductionManifest(dir)
				if err != nil {
					errCh <- fmt.Errorf("LoadProductionManifest: %w", err)
					return
				}
				if m.Generation < lastGen {
					errCh <- fmt.Errorf("manifest generation regressed: %d < %d", m.Generation, lastGen)
					return
				}
				lastGen = m.Generation
			}
		}
	}()

	var writerWG sync.WaitGroup
	// Concurrent Integrate & integrateWithManifest (from stale snapshot) writers.
	for i := 1; i < numSegs; i++ {
		i := i
		writerWG.Add(1)
		go func() {
			defer writerWG.Done()
			tx := uint64(i + 1)
			agg := NewAggregator(dir)
			var err error
			if i%2 == 0 {
				_, err = agg.integrateWithManifest(1, tx, segTrios[i], staleSnapshot)
			} else {
				_, err = agg.Integrate(1, tx, segTrios[i])
			}
			if err != nil {
				errCh <- fmt.Errorf("integrate %d: %w", i, err)
			}
		}()
	}

	// Concurrent UpdateHotPruneProgress & UpdateStateChangeIndexPruneProgress writers.
	writerWG.Add(2)
	go func() {
		defer writerWG.Done()
		for step := uint64(1); step <= 20; step++ {
			if err := UpdateHotPruneProgress(dir, step*5, step*25); err != nil {
				errCh <- fmt.Errorf("UpdateHotPruneProgress(%d): %w", step, err)
				return
			}
		}
	}()
	go func() {
		defer writerWG.Done()
		for step := uint64(1); step <= 15; step++ {
			if err := UpdateStateChangeIndexPruneProgress(dir, step*6); err != nil {
				errCh <- fmt.Errorf("UpdateStateChangeIndexPruneProgress(%d): %w", step, err)
				return
			}
		}
	}()

	// Concurrent EnsureProductionManifestChainIdentity writers.
	for g := 0; g < 4; g++ {
		writerWG.Add(1)
		go func() {
			defer writerWG.Done()
			if _, err := EnsureProductionManifestChainIdentity(dir, identity); err != nil {
				errCh <- fmt.Errorf("EnsureProductionManifestChainIdentity: %w", err)
			}
		}()
	}

	writerWG.Wait()
	close(stopReaders)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	final, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest(final): %v", err)
	}
	if err := final.ValidateChainIdentity(identity); err != nil {
		t.Fatalf("ChainIdentity lost or corrupted: %v", err)
	}
	if final.Progress == nil ||
		final.Progress.HotPruneBlockNum != 100 ||
		final.Progress.HotPruneTxNum != 500 ||
		final.Progress.StateChangeIndexPruneBlockNum != 90 {
		t.Fatalf("Progress watermarks lost or regressed: got %+v, want (block=100, tx=500, idx=90)", final.Progress)
	}
	presentPaths := make(map[string]struct{}, len(final.Segments))
	for _, seg := range final.Segments {
		presentPaths[seg.Path] = struct{}{}
	}
	for wantPath := range expectedPaths {
		if _, ok := presentPaths[wantPath]; !ok {
			t.Fatalf("concurrent publication lost segment %q (final has %d segments)", wantPath, len(final.Segments))
		}
	}
}

type panickingCBPhysicalFile struct {
	compressedBlockPhysicalFile
	panicked atomic.Bool
	entered  chan struct{}
	release  chan struct{}
}

func (p *panickingCBPhysicalFile) ReadAt(b []byte, off int64) (int, error) {
	if p.panicked.CompareAndSwap(false, true) {
		close(p.entered)
		<-p.release
		panic("injected compressed-block decode panic")
	}
	return p.compressedBlockPhysicalFile.ReadAt(b, off)
}

// STORAGE-13: singleflight waiters must unblock cleanly with an error if the
// leader panics in compressedBlockReader.getBlockShared or manifestDecodeCache.decodeObserved.
func TestStorage13_SingleflightPanicDoesNotDeadlockWaiters(t *testing.T) {
	t.Run("compressed_block_getBlockShared", func(t *testing.T) {
		dir := t.TempDir()
		recs := [][]byte{bytes.Repeat([]byte{0x7a}, 512), bytes.Repeat([]byte{0x5b}, 512)}
		path, _ := writeCompressedBlockRecords(t, dir, 1, recs)

		r, err := openCompressedBlockReader(path)
		if err != nil {
			t.Fatalf("openCompressedBlockReader: %v", err)
		}
		defer r.Close()
		shared := newCompressedBlockSharedCache(1 << 20)
		defer shared.close()
		r.attachSharedBlockCache(shared)

		wrapper := &panickingCBPhysicalFile{
			compressedBlockPhysicalFile: r.f,
			entered:                     make(chan struct{}),
			release:                     make(chan struct{}),
		}
		r.f = wrapper

		leaderPanic := make(chan any, 1)
		go func() {
			defer func() {
				leaderPanic <- recover()
			}()
			_, _ = r.getBlockShared(0)
		}()

		<-wrapper.entered

		waiterErr := make(chan error, 1)
		go func() {
			_, err := r.getBlockShared(0)
			waiterErr <- err
		}()

		// Wait deterministically until the waiter registers on r.inflight[0].
		deadline := time.Now().Add(2 * time.Second)
		for {
			r.mu.Lock()
			joined := r.inflight[0] != nil && r.inflight[0].shared
			r.mu.Unlock()
			if joined {
				break
			}
			if time.Now().After(deadline) {
				close(wrapper.release)
				t.Fatal("waiter did not join compressed-block inflight decode")
			}
			runtime.Gosched()
		}
		close(wrapper.release)

		select {
		case p := <-leaderPanic:
			if p == nil {
				t.Fatal("expected leader panic to propagate")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for leader panic")
		}

		select {
		case err := <-waiterErr:
			if err == nil {
				t.Fatal("expected waiter to receive non-nil panic error")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("waiter deadlocked after leader panic in getBlockShared")
		}

		// Subsequent call must succeed cleanly without stale inflight entry.
		got, err := r.getBlockShared(0)
		if err != nil {
			t.Fatalf("subsequent getBlockShared(0) failed: %v", err)
		}
		if !bytes.Equal(got, recs[0]) {
			t.Fatalf("subsequent getBlockShared(0) mismatch")
		}
	})

	t.Run("manifest_cache_decodeObserved", func(t *testing.T) {
		m := manifestValidationFixture(1)
		data, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var panicked atomic.Bool

		var cache manifestDecodeCache
		cache.decodeFn = func(raw []byte) (*Manifest, error) {
			if panicked.CompareAndSwap(false, true) {
				close(entered)
				<-release
				panic("injected manifest decode panic")
			}
			return decodeManifest(raw)
		}

		leaderPanic := make(chan any, 1)
		go func() {
			defer func() {
				leaderPanic <- recover()
			}()
			_, _ = cache.decodeMode(bytes.Clone(data), true, 16<<20, false)
		}()

		<-entered

		waiterErr := make(chan error, 1)
		go func() {
			_, err := cache.decodeMode(bytes.Clone(data), true, 16<<20, false)
			waiterErr <- err
		}()

		// Wait until waiter joins the active flight.
		deadline := time.Now().Add(2 * time.Second)
		for {
			cache.mu.Lock()
			joined := cache.flight != nil && cache.flight.shared
			cache.mu.Unlock()
			if joined {
				break
			}
			if time.Now().After(deadline) {
				close(release)
				t.Fatal("waiter did not join manifest decode flight")
			}
			runtime.Gosched()
		}
		close(release)

		select {
		case p := <-leaderPanic:
			if p == nil {
				t.Fatal("expected leader panic to propagate")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for manifest leader panic")
		}

		select {
		case err := <-waiterErr:
			if err == nil {
				t.Fatal("expected manifest waiter to receive non-nil error after leader panic")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("waiter deadlocked after leader panic in decodeObserved")
		}

		// Subsequent decode must succeed cleanly.
		loaded, err := cache.decodeMode(bytes.Clone(data), true, 16<<20, false)
		if err != nil || loaded == nil || loaded.Generation != m.Generation {
			t.Fatalf("subsequent decodeMode failed: loaded=%+v err=%v", loaded, err)
		}
	})
}

// STORAGE-14: rapid 404 requests must not trigger unbounded disk reload & SHA-256
// storms, while newly published catalog changes on disk are served promptly.
func TestStorage14_HTTPServer404RateLimitAndPromptCatalogRefresh(t *testing.T) {
	dir, _, _ := writeVerifiableHistoryManifest(t)
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if _, err := PublishSignedSnapshotCatalog(dir, privateKey); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog(1): %v", err)
	}

	var nowMu sync.Mutex
	fakeNow := time.Unix(1_700_000_000, 0)
	var reloads atomic.Int64

	server := NewHTTPServer(HTTPServerConfig{Addr: "127.0.0.1:0", Dir: dir})
	server.nowFn = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return fakeNow
	}
	server.loadRegistryFn = func(d string, hasCatalog bool) (map[string]string, error) {
		reloads.Add(1)
		return loadPublishedHTTPRegistry(d, hasCatalog)
	}
	if _, err := server.refreshRegistry(true); err != nil {
		t.Fatalf("initial refreshRegistry: %v", err)
	}
	if got := reloads.Load(); got != 1 {
		t.Fatalf("initial reload count = %d, want 1", got)
	}

	// Issue 100 rapid 404 requests (50 sequential + 50 concurrent).
	for i := 0; i < 50; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/missing-seq-%d.seg", i), nil)
		server.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("seq 404 #%d status = %d, want 404", i, rec.Code)
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/missing-conc-%d.seg", i), nil)
			server.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Errorf("conc 404 #%d status = %d, want 404", i, rec.Code)
			}
		}()
	}
	wg.Wait()

	if got := reloads.Load(); got > 2 {
		t.Fatalf("100 rapid 404 requests triggered %d disk reloads, want <= 2", got)
	}

	// Publish a brand-new generation + signed catalog WITHOUT advancing the clock.
	evRef, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{}, dir, "event-logs/http-new-1-10.evlog", 1, 10)
	if err != nil {
		t.Fatalf("BuildEventLogV5SegmentFromReader: %v", err)
	}
	cur, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(cur.VisibleTxStart, cur.VisibleTxEnd, []SegmentRef{evRef}); err != nil {
		t.Fatalf("Integrate new segment: %v", err)
	}
	catalog2, err := PublishSignedSnapshotCatalog(dir, privateKey)
	if err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog(2): %v", err)
	}

	// Newly published file must be served immediately (stat identity changed!).
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/"+evRef.Path, nil)
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET newly published %s status = %d, want 200", evRef.Path, rec.Code)
	}
	recMan := httptest.NewRecorder()
	reqMan := httptest.NewRequest(http.MethodGet, "/"+catalog2.ManifestPath, nil)
	server.ServeHTTP(recMan, reqMan)
	if recMan.Code != http.StatusOK {
		t.Fatalf("GET newly published manifest %s status = %d, want 200", catalog2.ManifestPath, recMan.Code)
	}
	if got := reloads.Load(); got != 2 {
		t.Fatalf("reload count after catalog publish = %d, want 2", got)
	}

	// Advancing past cooldown allows one coalesced refresh on subsequent 404 burst.
	nowMu.Lock()
	fakeNow = fakeNow.Add(2 * defaultHTTPServerForceRefreshCooldown)
	nowMu.Unlock()
	beforeBurst := reloads.Load()
	for i := 0; i < 20; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/post-cooldown-%d", i), nil)
		server.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("post-cooldown 404 #%d status = %d, want 404", i, rec.Code)
		}
	}
	if delta := reloads.Load() - beforeBurst; delta != 1 {
		t.Fatalf("post-cooldown 20 rapid 404s triggered %d reloads, want 1", delta)
	}
}

func buildTestEventLogV5SegmentWithData(t *testing.T, dir, relPath string, baseBlock uint64, rowCount int) SegmentRef {
	t.Helper()
	rows := make([]EventLog, 0, rowCount)
	addr := common.BytesToAddress(eventLogTestAddress(byte(baseBlock%200 + 1)))
	rawAddr := eventLogV3PayloadAddress(addr)
	for i := 0; i < rowCount; i++ {
		block := baseBlock + uint64(i/10)
		var txHash, blockHash, t0, t1 common.Hash
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		binary.BigEndian.PutUint64(blockHash[24:], block)
		binary.BigEndian.PutUint64(t0[24:], uint64(i%64+1))
		binary.BigEndian.PutUint64(t1[24:], uint64(i+1))
		rows = append(rows, EventLog{
			BlockNum:  block,
			TxIndex:   uint64(i % 10),
			LogIndex:  uint64(i % 10),
			TxHash:    txHash,
			BlockHash: blockHash,
			Address:   addr,
			Log: &corepb.TransactionInfo_Log{
				Address: rawAddr,
				Topics:  [][]byte{t0[:], t1[:]},
				Data:    bytes.Repeat([]byte{byte(i)}, 64),
			},
		})
	}
	ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, relPath, baseBlock, baseBlock+uint64(rowCount/10))
	if err != nil {
		t.Fatalf("BuildEventLogV5SegmentFromReader(%s): %v", relPath, err)
	}
	return ref
}

// STORAGE-16: EventLog segment caches must be included in SnapshotHeapCacheBudget,
// scaled under constrained GOMEMLIMIT, tracked in bytes, and evicted by byte budget
// before 32 FDs without closing actively referenced segments.
func TestStorage16_EventLogHeapBudgetScalingAndByteEviction(t *testing.T) {
	t.Run("budget_scaling_and_total_accounting", func(t *testing.T) {
		defImm := DefaultImmutableReadCacheConfig()
		if defImm.EventLogMaxReaders != DefaultImmutableEventLogCacheReaders || defImm.EventLogMaxBytes != DefaultImmutableEventLogCacheBytes {
			t.Fatalf("unexpected EventLog defaults: %+v", defImm)
		}
		noEvLog := defImm
		noEvLog.EventLogMaxBytes = -1
		if diff := defImm.TotalBudgetBytes() - noEvLog.TotalBudgetBytes(); diff != DefaultImmutableEventLogCacheBytes {
			t.Fatalf("TotalBudgetBytes delta without EventLog = %d, want %d", diff, DefaultImmutableEventLogCacheBytes)
		}

		def := DefaultSnapshotHeapCacheBudget()
		if got := SnapshotHeapCacheBudgetForHeapLimit(8 << 30); got.ImmutableReadCache != def.ImmutableReadCache {
			t.Fatalf("8 GiB limit unexpectedly scaled ImmutableReadCache: got=%+v want=%+v", got.ImmutableReadCache, def.ImmutableReadCache)
		}

		small := SnapshotHeapCacheBudgetForHeapLimit(2 << 30)
		if small.ImmutableReadCache.EventLogMaxBytes >= def.ImmutableReadCache.EventLogMaxBytes || small.ImmutableReadCache.EventLogMaxBytes < 8<<20 {
			t.Fatalf("2 GiB EventLogMaxBytes = %d, want in [8 MiB, %d)", small.ImmutableReadCache.EventLogMaxBytes, def.ImmutableReadCache.EventLogMaxBytes)
		}
		if small.ImmutableReadCache.EventLogMaxReaders >= def.ImmutableReadCache.EventLogMaxReaders || small.ImmutableReadCache.EventLogMaxReaders < 8 {
			t.Fatalf("2 GiB EventLogMaxReaders = %d, want in [8, %d)", small.ImmutableReadCache.EventLogMaxReaders, def.ImmutableReadCache.EventLogMaxReaders)
		}

		tiny := SnapshotHeapCacheBudgetForHeapLimit(256 << 20)
		if tiny.ImmutableReadCache.EventLogMaxBytes != 8<<20 || tiny.ImmutableReadCache.EventLogMaxReaders != 8 {
			t.Fatalf("256 MiB EventLog floor = (%d bytes, %d readers), want (8 MiB, 8)",
				tiny.ImmutableReadCache.EventLogMaxBytes, tiny.ImmutableReadCache.EventLogMaxReaders)
		}
	})

	t.Run("byte_budget_eviction_and_active_ref_safety", func(t *testing.T) {
		dir := t.TempDir()
		refs := make([]SegmentRef, 4)
		for i := range refs {
			refs[i] = buildTestEventLogV5SegmentWithData(t, dir, fmt.Sprintf("event-logs/budget-%d.evlog", i), uint64(i*100+1), 300)
		}

		// Allow 32 FDs, but tighten EventLogMaxBytes so at most ~1-2 warmed segments fit.
		const smallByteBudget = 160 << 10
		cfg := DefaultImmutableReadCacheConfig()
		cfg.EventLogMaxReaders = 32
		cfg.EventLogMaxBytes = smallByteBudget
		cache := newImmutableReadCache(dir, cfg)
		defer cache.Close()

		// Acquire seg0 and keep it actively borrowed while reading it to grow its internal caches.
		seg0, rel0, err := cache.acquireEventLogSegment(dir, refs[0])
		if err != nil {
			t.Fatalf("acquire seg0: %v", err)
		}
		var rows0 int
		if err := seg0.IterateLogs(refs[0].FromTxNum, refs[0].ToTxNum, EventLogFilter{}, func(EventLog) (bool, error) {
			rows0++
			return true, nil
		}); err != nil {
			_ = rel0()
			t.Fatalf("IterateLogs(seg0): %v", err)
		}
		if rows0 != 300 {
			_ = rel0()
			t.Fatalf("seg0 rows = %d, want 300", rows0)
		}
		if seg0.CachedBytes() <= immutableEventLogBaseChargeBytes {
			_ = rel0()
			t.Fatalf("expected seg0 CachedBytes (%d) > base (%d)", seg0.CachedBytes(), immutableEventLogBaseChargeBytes)
		}

		// Acquire, warm, and release seg1..seg3; byte-budget eviction must trigger well before 32 FDs.
		for i := 1; i < len(refs); i++ {
			seg, rel, err := cache.acquireEventLogSegment(dir, refs[i])
			if err != nil {
				_ = rel0()
				t.Fatalf("acquire seg%d: %v", i, err)
			}
			if err := seg.IterateLogs(refs[i].FromTxNum, refs[i].ToTxNum, EventLogFilter{}, func(EventLog) (bool, error) {
				return true, nil
			}); err != nil {
				_ = rel()
				_ = rel0()
				t.Fatalf("IterateLogs(seg%d): %v", i, err)
			}
			if err := rel(); err != nil {
				_ = rel0()
				t.Fatalf("release seg%d: %v", i, err)
			}
		}

		st := cache.Stats()
		if st.EventLogOpenFDs >= len(refs) {
			_ = rel0()
			t.Fatalf("byte-budget eviction did not kick in below 32 FDs: stats=%+v", st)
		}
		if st.EventLogBytes > smallByteBudget {
			_ = rel0()
			t.Fatalf("EventLogBytes = %d exceeds budget %d", st.EventLogBytes, smallByteBudget)
		}
		if st.Evictions == 0 {
			_ = rel0()
			t.Fatalf("expected Evictions > 0, got %+v", st)
		}
		if st.EventLogRetiredFDs != 1 || st.EventLogRetiredBytes <= immutableEventLogBaseChargeBytes {
			_ = rel0()
			t.Fatalf("expected evicted-but-referenced seg0 tracked in retired occupancy: stats=%+v", st)
		}

		// Actively borrowed seg0 MUST remain readable even after LRU eviction!
		var reread int
		if err := seg0.IterateLogs(refs[0].FromTxNum, refs[0].ToTxNum, EventLogFilter{}, func(EventLog) (bool, error) {
			reread++
			return true, nil
		}); err != nil || reread != 300 {
			_ = rel0()
			t.Fatalf("borrowed seg0 broken after LRU eviction: reread=%d err=%v", reread, err)
		}

		if err := rel0(); err != nil {
			t.Fatalf("release seg0: %v", err)
		}
		stAfter := cache.Stats()
		if stAfter.EventLogRetiredFDs != 0 || stAfter.EventLogRetiredBytes != 0 {
			t.Fatalf("retired seg0 not reclaimed after release: stats=%+v", stAfter)
		}
	})
}

// STORAGE-17: HistoryColdRangeCache.record must reuse evicted slots via free list
// in O(1) without double-evicting when full.
func TestStorage17_HistoryColdRangeCacheFreeListNoDoubleEviction(t *testing.T) {
	t.Cleanup(func() {
		ApplySnapshotHeapCacheBudgetForHeapLimit(0)
	})
	ApplySnapshotHeapCacheBudgetForHeapLimit(0)

	c := NewHistoryColdRangeCache()
	gen := c.ensureEpoch(1, 1)
	maxBytes, maxEntries := activeColdRangeCacheLimits()

	makeKey := func(i int) coldRangeCacheKey {
		var owner common.Address
		owner[0] = 0x41
		binary.BigEndian.PutUint64(owner[13:], uint64(i))
		return coldRangeCacheKey{
			flat:  rawdb.StateFlatDomainAccountLatest,
			owner: owner,
			key:   "k",
		}
	}

	// Fill cache to maxEntries with all slots having used=true.
	for i := 0; i < maxEntries; i++ {
		c.record(gen, makeKey(i), 1, 1, 100, nil)
	}
	c.mu.Lock()
	if len(c.index) != maxEntries || len(c.slots) != maxEntries || len(c.free) != 0 {
		c.mu.Unlock()
		t.Fatalf("filled state unexpected: index=%d slots=%d free=%d want=%d", len(c.index), len(c.slots), len(c.free), maxEntries)
	}
	c.mu.Unlock()

	// Inserting 1 new entry when full with all used=true must evict exactly 1 entry
	// and reuse its freed slot in O(1), keeping population == maxEntries (not maxEntries-1).
	c.record(gen, makeKey(maxEntries), 1, 1, 100, nil)
	c.mu.Lock()
	if len(c.index) != maxEntries {
		c.mu.Unlock()
		t.Fatalf("double eviction detected: population=%d, want %d", len(c.index), maxEntries)
	}
	if len(c.index)+len(c.free) != len(c.slots) {
		c.mu.Unlock()
		t.Fatalf("slot invariant violated: index=%d free=%d slots=%d", len(c.index), len(c.free), len(c.slots))
	}
	c.mu.Unlock()

	// Churn 20,000 more entries and verify O(1) reuse + invariants + byte cap.
	for i := maxEntries + 1; i < maxEntries+20_000; i++ {
		c.record(gen, makeKey(i), 1, 1, 100, nil)
	}
	c.mu.Lock()
	if len(c.index) != maxEntries || len(c.slots) != maxEntries || len(c.free) != 0 {
		c.mu.Unlock()
		t.Fatalf("post-churn state unexpected: index=%d free=%d slots=%d want=%d", len(c.index), len(c.free), len(c.slots), maxEntries)
	}
	if c.usedBytes > maxBytes {
		c.mu.Unlock()
		t.Fatalf("usedBytes=%d exceeded cap=%d", c.usedBytes, maxBytes)
	}
	c.mu.Unlock()

	// Trigger byte-pressure eviction via evictLocked (growing an existing entry) and verify Reset clears free list.
	bigHit := &rawdb.StateDomainChange{
		BlockNum: 10,
		TxNum:    10,
		Prev:     bytes.Repeat([]byte{0xab}, 64<<10),
	}
	for i := maxEntries + 19_000; i < maxEntries+19_600; i++ {
		c.record(gen, makeKey(i), 1, 1, 100, bigHit)
	}
	c.mu.Lock()
	if len(c.index)+len(c.free) != len(c.slots) {
		c.mu.Unlock()
		t.Fatalf("post-byte-eviction invariant violated: index=%d free=%d slots=%d", len(c.index), len(c.free), len(c.slots))
	}
	if c.usedBytes > maxBytes {
		c.mu.Unlock()
		t.Fatalf("usedBytes=%d exceeded cap=%d after large hits", c.usedBytes, maxBytes)
	}
	c.mu.Unlock()

	c.Reset()
	c.mu.Lock()
	freeLen := len(c.free)
	c.mu.Unlock()
	if freeLen != 0 {
		t.Fatalf("Reset left non-empty free list: %d", freeLen)
	}
}

func BenchmarkHistoryColdRangeCacheRecord(b *testing.B) {
	ApplySnapshotHeapCacheBudgetForHeapLimit(0)
	c := NewHistoryColdRangeCache()
	gen := c.ensureEpoch(1, 1)
	_, maxEntries := activeColdRangeCacheLimits()

	keys := make([]coldRangeCacheKey, maxEntries+4096)
	for i := range keys {
		var owner common.Address
		owner[0] = 0x41
		binary.BigEndian.PutUint64(owner[13:], uint64(i))
		keys[i] = coldRangeCacheKey{
			flat:  rawdb.StateFlatDomainAccountLatest,
			owner: owner,
			key:   "k",
		}
	}
	for i := 0; i < maxEntries; i++ {
		c.record(gen, keys[i], 1, 1, 100, nil)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.record(gen, keys[i%len(keys)], 1, 1, 100, nil)
	}
}

// STORAGE-20: unionManySortedUint64 must produce exact sorted deduplicated
// output without O(K^2 * L) copy amplification across EventLog OR filters.
func TestStorage20_UnionManySortedUint64AndEventLogORFilter(t *testing.T) {
	pairwiseRef := func(lists [][]uint64) []uint64 {
		var out []uint64
		for _, l := range lists {
			out = unionSortedUint64(out, l)
		}
		return out
	}

	// Single non-empty list must return directly without copying.
	single := []uint64{3, 7, 11}
	gotSingle := unionManySortedUint64([][]uint64{nil, single, {}})
	if len(gotSingle) != len(single) || &gotSingle[0] != &single[0] {
		t.Fatalf("single non-empty list unexpectedly copied: got=%v", gotSingle)
	}

	for _, k := range []int{0, 1, 2, 3, 16, 17, 64} {
		t.Run(fmt.Sprintf("disjoint_k=%d", k), func(t *testing.T) {
			lists := make([][]uint64, k)
			for i := 0; i < k; i++ {
				list := make([]uint64, 50)
				for j := range list {
					list[j] = uint64(j*k + i)
				}
				lists[i] = list
			}
			got := unionManySortedUint64(lists)
			want := pairwiseRef(lists)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("disjoint k=%d mismatch: len(got)=%d len(want)=%d", k, len(got), len(want))
			}
		})

		t.Run(fmt.Sprintf("overlapping_k=%d", k), func(t *testing.T) {
			lists := make([][]uint64, 0, k+2)
			lists = append(lists, nil)
			for i := 0; i < k; i++ {
				list := make([]uint64, 40)
				for j := range list {
					list[j] = uint64(i*5 + j*2)
				}
				lists = append(lists, list)
			}
			lists = append(lists, []uint64{})
			got := unionManySortedUint64(lists)
			want := pairwiseRef(lists)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("overlapping k=%d mismatch: len(got)=%d len(want)=%d", k, len(got), len(want))
			}
			for i := 1; i < len(got); i++ {
				if got[i] <= got[i-1] {
					t.Fatalf("output not strictly increasing at %d: %d <= %d", i, got[i], got[i-1])
				}
			}
		})
	}

	// End-to-end check on an EventLog V5 segment with 20-topic OR filter.
	dir := t.TempDir()
	ref := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/or-filter.evlog", 1, 200)
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	defer seg.Close()

	topics := make([]common.Hash, 20)
	wantTopics := make(map[common.Hash]struct{}, len(topics))
	for i := range topics {
		binary.BigEndian.PutUint64(topics[i][24:], uint64(i*2+1))
		wantTopics[topics[i]] = struct{}{}
	}
	filter := EventLogFilter{Topics: [][]common.Hash{topics}}
	rows, hasFilter, err := seg.lookupEventLogV3CandidateRowsInRange(filter, 0, seg.header.rowCount)
	if err != nil || !hasFilter {
		t.Fatalf("lookupEventLogV3CandidateRowsInRange: has=%v err=%v", hasFilter, err)
	}
	for i := 1; i < len(rows); i++ {
		if rows[i] <= rows[i-1] {
			t.Fatalf("candidate rows not strictly increasing: %v", rows)
		}
	}
	var matched int
	if err := seg.IterateLogs(ref.FromTxNum, ref.ToTxNum, filter, func(row EventLog) (bool, error) {
		if len(row.Log.Topics) == 0 {
			return false, errors.New("missing topic")
		}
		if _, ok := wantTopics[common.BytesToHash(row.Log.Topics[0])]; !ok {
			return false, errors.New("unexpected topic matched")
		}
		matched++
		return true, nil
	}); err != nil {
		t.Fatalf("IterateLogs OR-filter: %v", err)
	}
	if matched != len(rows) || matched == 0 {
		t.Fatalf("OR-filter matched=%d candidateRows=%d", matched, len(rows))
	}
}

func BenchmarkUnionManySortedUint64(b *testing.B) {
	const (
		k = 64
		l = 100
	)
	lists := make([][]uint64, k)
	for i := 0; i < k; i++ {
		list := make([]uint64, l)
		for j := 0; j < l; j++ {
			list[j] = uint64(j*k + i)
		}
		lists[i] = list
	}

	b.Run("kway_heap_64x100", func(b *testing.B) {
		b.ReportAllocs()
		var sink []uint64
		for i := 0; i < b.N; i++ {
			sink = unionManySortedUint64(lists)
		}
		if len(sink) != k*l {
			b.Fatalf("len(sink)=%d, want %d", len(sink), k*l)
		}
	})

	b.Run("legacy_pairwise_fold_64x100", func(b *testing.B) {
		b.ReportAllocs()
		var sink []uint64
		for i := 0; i < b.N; i++ {
			var acc []uint64
			for _, list := range lists {
				acc = unionSortedUint64(acc, list)
			}
			sink = acc
		}
		if len(sink) != k*l {
			b.Fatalf("len(sink)=%d, want %d", len(sink), k*l)
		}
	})
}

// STORAGE-21: canSkipHash and newScanCursorWithHash must match canSkip /
// newScanCursor across storage and aux-KV queries while eliminating repeated SHA-256 hashing.
func TestStorage21_HashedRoutingCanSkipHashEquivalence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0x71)
	slotHit := storageRoutingTestSlot(7)
	slotLate := storageRoutingTestSlot(99)
	slotMiss := storageRoutingTestSlot(404)

	var refs []SegmentRef
	for tx := uint64(1); tx <= 40; tx++ {
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(tx, owner, storageRoutingTestSlot(1000+tx), "filler"),
			{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        2,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractRuntimeState,
				Key:        []byte(fmt.Sprintf("aux-%d", tx)),
				PrevExists: true,
				Prev:       []byte("aux-prev"),
			},
		}
		if tx == 5 {
			c := storageRoutingTestChange(tx, owner, slotHit, "hit-5")
			c.Seq = 3
			changes = append(changes, c)
		}
		if tx == 36 {
			c := storageRoutingTestChange(tx, owner, slotLate, "late-36")
			c.Seq = 3
			changes = append(changes, c)
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        4,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractRuntimeState,
				Key:        []byte("aux-late"),
				PrevExists: true,
				Prev:       []byte("aux-late-prev"),
			})
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, changes...)...)
	}
	if err := PublishManifest(dir, NewManifest(1, 40, refs)); err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	storPolicy := storageRoutingShardPolicy{maxSources: 40, targetRows: 1_000_000, targetBytes: 64 << 20}
	storRef, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 40, storageRoutingIdleDictionaryKeys, storPolicy, true)
	if err != nil || !built {
		t.Fatalf("buildStorageHistoryRoutingWithPolicy: built=%v err=%v", built, err)
	}
	m, err = NewAggregator(dir).Integrate(1, 40, []SegmentRef{storRef})
	if err != nil {
		t.Fatal(err)
	}
	auxPolicy := hashedRoutingShardPolicy{maxSources: 40, targetRows: 1_000_000, targetBytes: 64 << 20}
	auxRef, built, err := buildAuxKVHistoryRoutingWithPolicy(ctx, dir, m, 40, hashedRoutingIdleDictionaryKeys, auxPolicy, true)
	if err != nil || !built {
		t.Fatalf("buildAuxKVHistoryRoutingWithPolicy: built=%v err=%v", built, err)
	}
	m, err = NewAggregator(dir).Integrate(1, 40, []SegmentRef{auxRef})
	if err != nil {
		t.Fatal(err)
	}

	mView := manifestLookupView(m)
	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()
	storSet, err := openStorageHistoryRoutingSet(ctx, dir, mView, 1, 40, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer storSet.Close()
	auxSet, err := openAuxKVHistoryRoutingSet(ctx, dir, mView, 1, 40, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer auxSet.Close()

	sources := manifestHistorySources(mView).sources
	checkFamily := func(name string, set *hashedRoutingSet, keys [][]byte) {
		t.Helper()
		for _, key := range keys {
			kh := set.family.keyHash(key)
			for _, fromTx := range []uint64{1, 6, 35, 40} {
				curLegacy := set.newScanCursor(key, true)
				curHash := set.newScanCursorWithHash(kh, true)
				for _, s := range sources {
					h := mView.Segments[s.row]
					skip1, cov1, err1 := set.canSkip(ctx, h, s.id, fromTx, key)
					skip2, cov2, err2 := set.canSkipHash(ctx, h, s.id, fromTx, kh)
					if skip1 != skip2 || cov1 != cov2 || (err1 == nil) != (err2 == nil) {
						t.Fatalf("%s canSkip mismatch tx=%d from=%d: (%v,%v,%v) vs (%v,%v,%v)", name, h.FromTxNum, fromTx, skip1, cov1, err1, skip2, cov2, err2)
					}
					cSkip1, cCov1, cErr1 := curLegacy.canSkip(ctx, h, s.id, fromTx)
					cSkip2, cCov2, cErr2 := curHash.canSkip(ctx, h, s.id, fromTx)
					if cSkip1 != cSkip2 || cCov1 != cCov2 || (cErr1 == nil) != (cErr2 == nil) || cSkip1 != skip1 || cCov1 != cov1 {
						t.Fatalf("%s cursor mismatch tx=%d from=%d: legacy=(%v,%v,%v) hash=(%v,%v,%v)", name, h.FromTxNum, fromTx, cSkip1, cCov1, cErr1, cSkip2, cCov2, cErr2)
					}
				}
				// Uncovered pairID & out-of-range segment must match too.
				uncoveredID := [32]byte{0xff}
				s1, c1, e1 := set.canSkip(ctx, mView.Segments[sources[0].row], uncoveredID, fromTx, key)
				s2, c2, e2 := set.canSkipHash(ctx, mView.Segments[sources[0].row], uncoveredID, fromTx, kh)
				if s1 != s2 || c1 != c2 || (e1 == nil) != (e2 == nil) || c1 {
					t.Fatalf("%s uncovered mismatch: (%v,%v,%v) vs (%v,%v,%v)", name, s1, c1, e1, s2, c2, e2)
				}
				outOfRange := SegmentRef{FromTxNum: 100, ToTxNum: 100}
				s1, c1, e1 = set.canSkip(ctx, outOfRange, sources[0].id, fromTx, key)
				s2, c2, e2 = set.canSkipHash(ctx, outOfRange, sources[0].id, fromTx, kh)
				if s1 != s2 || c1 != c2 || (e1 == nil) != (e2 == nil) || c1 {
					t.Fatalf("%s out-of-range mismatch: (%v,%v,%v) vs (%v,%v,%v)", name, s1, c1, e1, s2, c2, e2)
				}
			}
		}
		// Error propagation parity when shard.openErr != nil.
		errSet := &hashedRoutingSet{
			family: set.family,
			shards: []hashedRoutingShardReader{{
				ref:     SegmentRef{FromTxNum: 1, ToTxNum: 40},
				openErr: errors.New("synthetic open error"),
			}},
		}
		kh := set.family.keyHash(keys[0])
		s1, c1, e1 := errSet.canSkip(ctx, mView.Segments[sources[0].row], sources[0].id, 1, keys[0])
		s2, c2, e2 := errSet.canSkipHash(ctx, mView.Segments[sources[0].row], sources[0].id, 1, kh)
		if s1 != s2 || c1 != c2 || e1 == nil || e2 == nil {
			t.Fatalf("%s openErr mismatch: (%v,%v,%v) vs (%v,%v,%v)", name, s1, c1, e1, s2, c2, e2)
		}
	}

	storageKeys := [][]byte{
		stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slotHit),
		stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slotLate),
		stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slotMiss),
	}
	auxKeys := [][]byte{
		stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractRuntimeState, []byte("aux-5")),
		stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractRuntimeState, []byte("aux-late")),
		stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractRuntimeState, []byte("aux-miss")),
	}
	checkFamily("storage", storSet, storageKeys)
	checkFamily("aux-kv", auxSet, auxKeys)
}

func BenchmarkHashedRoutingCanSkip(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	owner := coldBuilderOwner(0x88)
	const (
		numSources = 32
		numQueries = 64
	)

	var refs []SegmentRef
	for tx := uint64(1); tx <= numSources; tx++ {
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), "v"),
		}
		db := rawdb.NewMemoryDatabase()
		if err := rawdb.WriteStateTxRange(db, tx, common.Hash{byte(tx)}, tx, tx); err != nil {
			b.Fatal(err)
		}
		for _, c := range changes {
			if err := rawdb.WriteStateDomainChange(db, c); err != nil {
				b.Fatal(err)
			}
		}
		built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, stateDomainChangeHistorySegmentPath(tx, tx))
		_ = db.Close()
		if err != nil {
			b.Fatal(err)
		}
		refs = append(refs, built...)
	}
	if err := PublishManifest(dir, NewManifest(1, numSources, refs)); err != nil {
		b.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		b.Fatal(err)
	}
	policy := storageRoutingShardPolicy{maxSources: numSources, targetRows: 1_000_000, targetBytes: 64 << 20}
	storRef, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, numSources, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built {
		b.Fatalf("buildStorageHistoryRoutingWithPolicy: built=%v err=%v", built, err)
	}
	m, err = NewAggregator(dir).Integrate(1, numSources, []SegmentRef{storRef})
	if err != nil {
		b.Fatal(err)
	}
	mView := manifestLookupView(m)
	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()
	storSet, err := openStorageHistoryRoutingSet(ctx, dir, mView, 1, numSources, cache)
	if err != nil {
		b.Fatal(err)
	}
	defer storSet.Close()

	sources := manifestHistorySources(mView).sources
	queryKeys := make([][]byte, numQueries)
	queryHashes := make([][storageRoutingKeyHashBytes]byte, numQueries)
	for i := 0; i < numQueries; i++ {
		queryKeys[i] = stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, storageRoutingTestSlot(uint64(i+1)))
		queryHashes[i] = storageHistoryRoutingKeyHash(queryKeys[i])
	}
	// Warm the shard's lookupHash cache so the benchmark isolates per-source canSkip overhead.
	for i := range queryHashes {
		if _, _, err := storSet.canSkipHash(ctx, mView.Segments[sources[0].row], sources[0].id, 1, queryHashes[i]); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("canSkipHash_64x32", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, s := range sources {
				h := mView.Segments[s.row]
				for q := range queryHashes {
					if _, _, err := storSet.canSkipHash(ctx, h, s.id, 1, queryHashes[q]); err != nil {
						b.Fatal(err)
					}
				}
			}
		}
	})

	b.Run("legacy_canSkip_64x32", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, s := range sources {
				h := mView.Segments[s.row]
				for q := range queryKeys {
					if _, _, err := storSet.canSkip(ctx, h, s.id, 1, queryKeys[q]); err != nil {
						b.Fatal(err)
					}
				}
			}
		}
	})
}

// Re-review regression tests for P1 #1, #2, #3 and P2 #4, #5, #6, #7, #8.

func TestStorage12_ReconcileRejectsConflictingRewriteEpochRollbackAndChain(t *testing.T) {
	t.Run("conflicting_event_log_rewrite_rejected_under_lock", func(t *testing.T) {
		dir := t.TempDir()
		ref15 := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/orig-1-5.evlog", 1, 40)
		ref15.ToTxNum = 5
		if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref15})); err != nil {
			t.Fatal(err)
		}
		old, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}

		// Simulate concurrent compaction publishing a wider [1,10] event-log segment.
		ref110 := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/compacted-1-10.evlog", 1, 90)
		ref110.ToTxNum = 10
		if _, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{ref110}); err != nil {
			t.Fatalf("concurrent wider publish: %v", err)
		}

		rewriteRef := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/rewrite-1-5.evlog", 1, 40)
		rewriteRef.ToTxNum = 5
		if _, err := NewAggregator(dir).integrateWithManifestValidated(0, 0, []SegmentRef{rewriteRef}, old, func(current *Manifest) error {
			return validateEventLogRewriteTarget(current, 1, 5)
		}); err == nil {
			t.Fatal("expected conflicting [1,5] rewrite over concurrent [1,10] segment to fail closed")
		}

		after, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(after.Segments) != 1 || after.Segments[0].Path != ref110.Path || after.Segments[0].ToTxNum != 10 {
			t.Fatalf("wider [1,10] segment was overwritten: %+v", after.Segments)
		}
	})

	t.Run("generation_regression_epoch_and_chain_conflicts_rejected", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x61)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))

		idA := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x11}).Hex(), ForkConfigHash: checksumBytes([]byte("fork-a"))}
		idB := ChainIdentity{ChainID: 2, NetworkID: 2, GenesisHash: (common.Hash{0x22}).Hex(), ForkConfigHash: checksumBytes([]byte("fork-b"))}

		base := NewManifest(1, 1, refs1)
		base.Generation = 3
		base.HistoryStagingResetEpoch = 5
		base.Chain = &idA
		base.PagedDelegationCertified = true
		if err := PublishManifest(dir, base); err != nil {
			t.Fatal(err)
		}

		// (a) Generation regression: caller base has higher Generation than disk -> reject.
		higherOld := cloneManifest(base)
		higherOld.Generation = 4
		if _, err := NewAggregator(dir).integrateWithManifest(1, 2, refs2, higherOld); err == nil {
			t.Fatal("expected generation regression to fail closed")
		}

		// (b) Reset epoch divergence: caller base prepared under epoch 4 vs disk epoch 5 -> reject.
		oldEpoch := cloneManifest(base)
		oldEpoch.HistoryStagingResetEpoch = 4
		if _, err := NewAggregator(dir).integrateWithManifest(1, 2, refs2, oldEpoch); err == nil {
			t.Fatal("expected staging reset epoch divergence to fail closed")
		}

		// (c) Conflicting non-nil ChainIdentity -> reject.
		badChain := cloneManifest(base)
		badChain.Chain = &idB
		if _, err := NewAggregator(dir).integrateWithManifest(1, 2, refs2, badChain); err == nil {
			t.Fatal("expected conflicting ChainIdentity to fail closed")
		}

		// (d) Equal-generation PagedDelegationCertified / Retired divergence adopts disk safely.
		staleCert := cloneManifest(base)
		staleCert.PagedDelegationCertified = false
		updated, err := NewAggregator(dir).integrateWithManifest(1, 2, refs2, staleCert)
		if err != nil {
			t.Fatalf("integrateWithManifest(equal-gen PagedDelegationCertified): %v", err)
		}
		if !updated.PagedDelegationCertified {
			t.Fatal("expected equal-generation disk PagedDelegationCertified=true to be preserved")
		}
	})
}

func TestStorage11_StagingReadyClearedBeforeIntegrateError(t *testing.T) {
	dir := t.TempDir()
	owner := coldBuilderOwner(0x62)
	refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
	refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
	if err := PublishManifest(dir, NewManifest(1, 2, append(refs1, refs2...))); err != nil {
		t.Fatal(err)
	}

	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	key := filepath.Clean(abs)
	binding := &historyStagingRetentionBinding{ready: true}
	historyStagingRetention.Store(key, binding)
	t.Cleanup(func() { historyStagingRetention.Delete(key) })

	// Drive compactHistoryPass with a custom DomainCfg whose CompactHistory returns
	// an invalid SegmentRef (FromTxNum > ToTxNum) so NewAggregator(dir).Integrate fails.
	// stagingBinding.ready must already have been cleared to false before Integrate ran.
	regCfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change domain cfg")
	}
	regCfg.CompactHistoryContext = func(ctx context.Context, d string, cfg DomainCfg, sel historyCompactionSelection) ([]SegmentRef, error) {
		return []SegmentRef{{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: 99,
			ToTxNum:   1,
			Path:      "history/invalid-range.seg",
			Size:      1,
			Checksum:  checksumBytes([]byte("x")),
		}}, nil
	}
	if _, err := compactHistoryDomainContextWithOverride(context.Background(), dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}, &regCfg); err == nil {
		t.Fatal("expected compactHistoryDomainContextWithOverride to fail when Integrate rejects invalid refs")
	}
	if binding.isReady() {
		t.Fatal("expected staging binding ready=false before Integrate attempt so post-rename sync errors fail closed")
	}
}

func TestStorage11_EvictPathDuringEventLogOpenSkipsCaching(t *testing.T) {
	dir := t.TempDir()
	ref := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/evict-race.evlog", 1, 20)
	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()

	cache.openEventLogFn = func(d string, r SegmentRef) (*EventLogSegment, error) {
		seg, err := OpenEventLogSegment(d, r)
		if err != nil {
			return nil, err
		}
		// Simulate concurrent cleanup calling EvictPath + os.Remove while Open was off-lock.
		evictImmutableReadCachesForPath(d, r.Path)
		_ = os.Remove(filepath.Join(d, r.Path))
		return seg, nil
	}

	seg, rel, err := cache.acquireEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("acquireEventLogSegment: %v", err)
	}
	if st := cache.Stats(); st.EventLogOpenFDs != 0 || st.EventLogBytes != 0 {
		_ = rel()
		t.Fatalf("evicted-during-open segment was pinned in evLogLRU: stats=%+v", st)
	}
	// Caller can still read its private handle and cleanly close it on release.
	var count int
	if err := seg.IterateLogs(ref.FromTxNum, ref.ToTxNum, EventLogFilter{}, func(EventLog) (bool, error) {
		count++
		return true, nil
	}); err != nil || count != 20 {
		_ = rel()
		t.Fatalf("in-flight reader failed: count=%d err=%v", count, err)
	}
	if err := rel(); err != nil {
		t.Fatalf("release uncached handle: %v", err)
	}
}

func TestStorage16_EventLogIteratePanicReleasesReadersAndWorkers(t *testing.T) {
	for _, segCount := range []int{1, 3} {
		t.Run(fmt.Sprintf("segments=%d", segCount), func(t *testing.T) {
			dir := t.TempDir()
			refs := make([]SegmentRef, segCount)
			for i := 0; i < segCount; i++ {
				base := uint64(i*100 + 1)
				refs[i] = buildTestEventLogV5SegmentWithData(t, dir, fmt.Sprintf("event-logs/panic-%d.evlog", i), base, 40)
			}
			if err := PublishManifest(dir, NewManifest(0, 0, refs)); err != nil {
				t.Fatal(err)
			}
			mgr, err := OpenManager(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer mgr.Close()
			cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

			var panicked any
			func() {
				defer func() { panicked = recover() }()
				_ = mgr.iterateEventLogRefs(refs, 1, uint64(segCount*100), EventLogFilter{}, true, func(EventLog) (bool, error) {
					panic("injected callback panic")
				})
			}()
			if panicked == nil {
				t.Fatal("expected callback panic to propagate")
			}

			// Evicting every segment path must close all FDs immediately with zero
			// pinned retired refs (proving deferred release + worker drain ran on panic).
			for _, ref := range refs {
				cache.EvictPath(ref.Path)
			}
			st := cache.Stats()
			if st.EventLogOpenFDs != 0 || st.EventLogRetiredFDs != 0 || st.EventLogRetiredBytes != 0 {
				t.Fatalf("callback panic leaked EventLog refs/FDs: stats=%+v", st)
			}
		})
	}
}

func TestStorage16_RowFrameTopicSlabCapacityAccounting(t *testing.T) {
	dir := t.TempDir()
	// 512 rows with 1 topic each: decodeEventLogV3Rows allocates min(512*4, 4096)=2048
	// uint64s (16,384 bytes) for topicSlab, which is retained in full by row.topicIDs.
	rows := make([]EventLog, 512)
	addr := common.BytesToAddress(eventLogTestAddress(0x44))
	rawAddr := eventLogV3PayloadAddress(addr)
	for i := range rows {
		var txHash, blockHash, t0 common.Hash
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		binary.BigEndian.PutUint64(blockHash[24:], 1)
		binary.BigEndian.PutUint64(t0[24:], uint64(i+1))
		rows[i] = EventLog{
			BlockNum:  1,
			TxIndex:   uint64(i),
			LogIndex:  0,
			TxHash:    txHash,
			BlockHash: blockHash,
			Address:   addr,
			Log: &corepb.TransactionInfo_Log{
				Address: rawAddr,
				Topics:  [][]byte{t0[:]},
				Data:    []byte{byte(i)},
			},
		}
	}
	ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "event-logs/slab-1topic.evlog", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	if _, err := seg.readEventLogV3Row(0); err != nil {
		t.Fatal(err)
	}
	seg.cacheMu.Lock()
	gotSlotBytes := seg.v3.cacheRowSlots[0].bytes
	gotRowsCap := cap(seg.v3.cacheRowSlots[0].rows)
	seg.cacheMu.Unlock()

	wantMinBytes := gotRowsCap*int(unsafe.Sizeof(eventLogV3Row{})) + 2048*8
	if gotSlotBytes < wantMinBytes {
		t.Fatalf("row slot bytes = %d, want >= %d (full retained topicSlab capacity)", gotSlotBytes, wantMinBytes)
	}

	// Zero-topic frame must not charge unretained topicSlab capacity.
	noTopicRows := make([]EventLog, 512)
	for i := range noTopicRows {
		noTopicRows[i] = rows[i]
		noTopicRows[i].Log = &corepb.TransactionInfo_Log{Address: rawAddr, Data: []byte{byte(i)}}
	}
	refNoTopic, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: noTopicRows}, dir, "event-logs/slab-0topic.evlog", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	segNoTopic, err := OpenEventLogSegment(dir, refNoTopic)
	if err != nil {
		t.Fatal(err)
	}
	defer segNoTopic.Close()
	if _, err := segNoTopic.readEventLogV3Row(0); err != nil {
		t.Fatal(err)
	}
	segNoTopic.cacheMu.Lock()
	gotNoTopicBytes := segNoTopic.v3.cacheRowSlots[0].bytes
	wantNoTopicBytes := cap(segNoTopic.v3.cacheRowSlots[0].rows) * int(unsafe.Sizeof(eventLogV3Row{}))
	segNoTopic.cacheMu.Unlock()
	if gotNoTopicBytes != wantNoTopicBytes {
		t.Fatalf("0-topic row slot bytes = %d, want %d", gotNoTopicBytes, wantNoTopicBytes)
	}
}

func TestStorage14_HTTPServerFailedRefreshCooldownAndImmediateRecovery(t *testing.T) {
	dir, _, _ := writeVerifiableHistoryManifest(t)
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := PublishSignedSnapshotCatalog(dir, privateKey)
	if err != nil {
		t.Fatal(err)
	}

	var nowMu sync.Mutex
	fakeNow := time.Unix(1_700_000_000, 0)
	var reloads atomic.Int64

	server := NewHTTPServer(HTTPServerConfig{Addr: "127.0.0.1:0", Dir: dir})
	server.nowFn = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return fakeNow
	}
	server.loadRegistryFn = func(d string, hasCatalog bool) (map[string]string, error) {
		reloads.Add(1)
		return loadPublishedHTTPRegistry(d, hasCatalog)
	}

	// Corrupt snapshot-catalog.json on disk so registry refresh fails with 503.
	if err := os.WriteFile(filepath.Join(dir, SnapshotCatalogFile), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 25 rapid requests against unchanged corrupt catalog must all return 503
	// with only 1 disk reload during the cooldown window.
	for i := 0; i < 25; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/"+catalog.ManifestPath, nil)
		server.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("corrupt catalog req #%d status = %d, want 503", i, rec.Code)
		}
	}
	if got := reloads.Load(); got != 1 {
		t.Fatalf("25 rapid 503 requests triggered %d disk reloads, want 1", got)
	}

	// Republish valid catalog on disk WITHOUT advancing clock: next request must
	// detect the stat identity change, reload immediately, and return 200!
	catalogFixed, err := PublishSignedSnapshotCatalog(dir, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/"+catalogFixed.ManifestPath, nil)
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("post-repair GET status = %d, want 200", rec.Code)
	}
	if got := reloads.Load(); got != 2 {
		t.Fatalf("reload count after repair = %d, want 2", got)
	}
}

func TestStorage20_DuplicateTopicsDeduplicatedAndPreallocBounded(t *testing.T) {
	tA := common.Hash{0xaa}
	tB := common.Hash{0xbb}
	dupTopics := make([]common.Hash, 0, 64)
	for i := 0; i < 32; i++ {
		dupTopics = append(dupTopics, tA, tB)
	}
	dedup := eventLogFilterLookupTopics(dupTopics)
	if len(dedup) != 2 || dedup[0] != tA || dedup[1] != tB {
		t.Fatalf("eventLogFilterLookupTopics = %v, want [tA, tB]", dedup)
	}

	// 64 identical overlapping lists of 1,000 rows bounded by window maxCap=1,000
	// must preallocate at most 1,000 elements (not 64,000).
	base := make([]uint64, 1000)
	for i := range base {
		base[i] = uint64(i * 3)
	}
	lists := make([][]uint64, 64)
	for i := range lists {
		lists[i] = base
	}
	merged := unionManySortedUint64Bounded(lists, 1000)
	if !reflect.DeepEqual(merged, base) {
		t.Fatalf("bounded union mismatch: len=%d want=%d", len(merged), len(base))
	}
	if cap(merged) > 1000 {
		t.Fatalf("bounded union over-allocated cap=%d, want <= 1000", cap(merged))
	}

	// End-to-end duplicate-topic query on EventLog V5 segment.
	dir := t.TempDir()
	ref := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/dup-topics.evlog", 1, 200)
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	var target common.Hash
	binary.BigEndian.PutUint64(target[24:], 1)
	repeated := make([]common.Hash, 64)
	for i := range repeated {
		repeated[i] = target
	}
	rowsSingle, _, err := seg.lookupEventLogV3CandidateRowsInRange(EventLogFilter{Topics: [][]common.Hash{{target}}}, 0, seg.header.rowCount)
	if err != nil {
		t.Fatal(err)
	}
	rowsDup, _, err := seg.lookupEventLogV3CandidateRowsInRange(EventLogFilter{Topics: [][]common.Hash{repeated}}, 0, seg.header.rowCount)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rowsDup, rowsSingle) || len(rowsDup) == 0 {
		t.Fatalf("duplicate-topic lookup mismatch: got=%v want=%v", rowsDup, rowsSingle)
	}
}
