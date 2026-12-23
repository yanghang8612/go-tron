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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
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
		key := historyStagingRetentionKey(dir)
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
		if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
			t.Fatalf("PublishManifest: %v", err)
		}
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

	key := historyStagingRetentionKey(dir)
	binding := &historyStagingRetentionBinding{ready: true}
	historyStagingRetention.Store(key, binding)
	t.Cleanup(func() { historyStagingRetention.Delete(key) })

	// 1a) Definitive post-validate, pre-rename rejection (inverted range on an
	// ACTUALLY EXISTING 1-byte file so verifyAndSyncPhysicalSegmentRefs AND
	// validateHistoryCompactionTarget both pass and stagingBinding.ready is
	// temporarily cleared before validateSegment fails): manifest on disk is
	// untouched, so stagingBinding.ready MUST be restored to true!
	regCfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change domain cfg")
	}
	invalidRel := "history/invalid-range.seg"
	if err := os.WriteFile(filepath.Join(dir, invalidRel), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	regCfg.CompactHistoryContext = func(ctx context.Context, d string, cfg DomainCfg, sel historyCompactionSelection) ([]SegmentRef, error) {
		return []SegmentRef{{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: 99,
			ToTxNum:   1,
			Path:      invalidRel,
			Size:      1,
			Checksum:  checksumBytes([]byte("x")),
		}}, nil
	}
	if _, err := compactHistoryDomainContextWithOverride(context.Background(), dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}, &regCfg); err == nil {
		t.Fatal("expected compactHistoryDomainContextWithOverride to fail when validateSegment rejects inverted range")
	} else if !strings.Contains(err.Error(), "inverted") && !strings.Contains(err.Error(), "outside") {
		t.Fatalf("expected post-validate range validation error (not missing-file physical error), got: %v", err)
	}
	if !binding.isReady() {
		t.Fatal("expected staging binding ready=true to be restored on definitive post-validate pre-rename rejection")
	}
	if releaseRead, err := AcquireHistoryStagingPublicationRead(context.Background(), dir); err != nil {
		t.Fatalf("expected AcquireHistoryStagingPublicationRead to succeed after pre-rename rejection: %v", err)
	} else {
		releaseRead()
	}

	// 1b) Definitive pre-rename os.CreateTemp failure on a real valid merged
	// trio (root dir made read-only right before integrate so validate passes,
	// manifest.validate passes, and os.CreateTemp fails): stagingBinding.ready
	// MUST be restored to true!
	if os.Geteuid() != 0 {
		var chmodErr error
		prevHook := testBeforeCompactionIntegrateHook
		testBeforeCompactionIntegrateHook = func(d string) {
			if d == dir {
				chmodErr = os.Chmod(dir, 0o555)
			}
		}
		_, err := compactHistoryDomainContextWithSync(context.Background(), dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}, nil, syncSnapshotDir)
		testBeforeCompactionIntegrateHook = prevHook
		if restoreErr := os.Chmod(dir, 0o755); restoreErr != nil {
			t.Fatalf("restore root dir permissions: %v", restoreErr)
		}
		if chmodErr != nil {
			t.Fatalf("chmod root dir 0o555: %v", chmodErr)
		}
		if err == nil {
			t.Fatal("expected read-only root dir to fail manifest CreateTemp before rename")
		}
		if !errors.Is(err, os.ErrPermission) {
			t.Fatalf("expected permission error on manifest CreateTemp, got: %v", err)
		}
		if isManifestPostRenameSyncError(err) {
			t.Fatalf("pre-rename CreateTemp error must NOT be classified as post-rename sync error: %v", err)
		}
		if !binding.isReady() {
			t.Fatal("expected staging binding ready=true to be restored after pre-rename manifest CreateTemp failure")
		}
		if releaseRead, err := AcquireHistoryStagingPublicationRead(context.Background(), dir); err != nil {
			t.Fatalf("expected AcquireHistoryStagingPublicationRead to succeed after CreateTemp failure: %v", err)
		} else {
			releaseRead()
		}
	}

	// 2) Uncertain post-rename manifest sync error: stagingBinding.ready MUST
	// remain false so post-rename sync failures fail closed until cold
	// dependencies reconcile.
	errInjectedSync := errors.New("injected post-rename manifest sync error")
	if _, err := compactHistoryDomainContextWithSync(context.Background(), dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}, nil, func(string) error {
		return errInjectedSync
	}); !errors.Is(err, errInjectedSync) {
		t.Fatalf("expected injected sync error, got: %v", err)
	}
	if binding.isReady() {
		t.Fatal("expected staging binding ready=false after post-rename manifest sync error")
	}
	if _, err := AcquireHistoryStagingPublicationRead(context.Background(), dir); err == nil {
		t.Fatal("expected AcquireHistoryStagingPublicationRead to fail closed after post-rename manifest sync error")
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

// Round-2 re-review regression tests covering all 7 fixes (P1 #1-#4, P2 #5-#7)
// and all 5 requested coverage gaps.

type mutatingEventLogReader struct {
	eventLogRowsReader
	onIterate func()
	fired     atomic.Bool
}

func (r *mutatingEventLogReader) EventLogSourceBlockHash(fromBlock, toBlock uint64) (common.Hash, bool, error) {
	var h common.Hash
	binary.BigEndian.PutUint64(h[24:], toBlock)
	return h, true, nil
}

func (r *mutatingEventLogReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	if r.onIterate != nil && r.fired.CompareAndSwap(false, true) {
		r.onIterate()
	}
	return r.eventLogRowsReader.IterateEventLogs(fromBlock, toBlock, filter, fn)
}

func makeTestEventLogRows(fromBlock, toBlock uint64) []EventLog {
	addr := common.BytesToAddress(eventLogTestAddress(0x55))
	rawAddr := eventLogV3PayloadAddress(addr)
	rows := make([]EventLog, 0, int(toBlock-fromBlock+1))
	for blk := fromBlock; blk <= toBlock; blk++ {
		var txHash, blockHash, t0 common.Hash
		binary.BigEndian.PutUint64(txHash[24:], blk)
		binary.BigEndian.PutUint64(blockHash[24:], blk)
		binary.BigEndian.PutUint64(t0[24:], blk)
		rows = append(rows, EventLog{
			BlockNum:  blk,
			TxIndex:   0,
			LogIndex:  0,
			TxHash:    txHash,
			BlockHash: blockHash,
			Address:   addr,
			Log: &corepb.TransactionInfo_Log{
				Address: rawAddr,
				Topics:  [][]byte{t0[:]},
				Data:    []byte{byte(blk)},
			},
		})
	}
	return rows
}

func TestStorage12_MissingManifestBaselinePreservationAndAllEventLogPublishers(t *testing.T) {
	t.Run("missing_manifest_fails_closed_for_v4_migration_and_preserves_first_publication", func(t *testing.T) {
		dir := t.TempDir()
		ref15 := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/mig-1-5.evlog", 1, 10)
		ref15.ToTxNum = 5
		if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref15})); err != nil {
			t.Fatal(err)
		}
		old, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		// Delete manifest.json while migration/rewrite is building.
		if err := os.Remove(filepath.Join(dir, ManifestFile)); err != nil {
			t.Fatal(err)
		}
		loadedManifestCache.clear()

		candidate := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/mig-v4-1-5.evlog", 1, 10)
		candidate.ToTxNum = 5
		_, err = NewAggregator(dir).integrateWithManifestValidated(1, 5, []SegmentRef{candidate}, old, func(current *Manifest) error {
			if current == nil || current.Generation != old.Generation || !reflect.DeepEqual(current.Segments, old.Segments) {
				return errors.New("manifest changed")
			}
			return nil
		})
		if err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected ENOENT failure when manifest deleted during update, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, ManifestFile)); !os.IsNotExist(statErr) {
			t.Fatalf("deleted manifest.json was silently resurrected: statErr=%v", statErr)
		}

		// Intentional first publication (old == nil && ENOENT) must still succeed.
		firstDir := t.TempDir()
		firstRef := buildTestEventLogV5SegmentWithData(t, firstDir, "event-logs/first-1-5.evlog", 1, 10)
		firstRef.ToTxNum = 5
		published, err := NewAggregator(firstDir).integrateWithManifestValidated(0, 0, []SegmentRef{firstRef}, nil, func(current *Manifest) error {
			return validateEventLogRewriteTarget(current, 1, 5)
		})
		if err != nil || published == nil || published.Generation != 1 {
			t.Fatalf("first publication with old==nil failed: manifest=%+v err=%v", published, err)
		}
	})

	t.Run("build_event_logs_from_reader_preserves_initial_reconciliation_baseline", func(t *testing.T) {
		idA := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x11}).Hex(), ForkConfigHash: checksumBytes([]byte("fork-a"))}
		idB := ChainIdentity{ChainID: 2, NetworkID: 2, GenesisHash: (common.Hash{0x22}).Hex(), ForkConfigHash: checksumBytes([]byte("fork-b"))}

		cases := []struct {
			name   string
			mutate func(t *testing.T, dir string, initial *Manifest)
		}{
			{
				name: "generation_rollback",
				mutate: func(t *testing.T, dir string, initial *Manifest) {
					rolled := cloneManifest(initial)
					rolled.Generation = initial.Generation - 2
					if err := PublishManifest(dir, rolled); err != nil {
						t.Fatalf("publish rollback manifest: %v", err)
					}
				},
			},
			{
				name: "reset_epoch_transition",
				mutate: func(t *testing.T, dir string, initial *Manifest) {
					next := cloneManifest(initial)
					next.Generation++
					next.HistoryStagingResetEpoch++
					if err := PublishManifest(dir, next); err != nil {
						t.Fatalf("publish epoch transition: %v", err)
					}
				},
			},
			{
				name: "conflicting_chain_identity",
				mutate: func(t *testing.T, dir string, initial *Manifest) {
					next := cloneManifest(initial)
					next.Generation++
					next.Chain = &idB
					if err := PublishManifest(dir, next); err != nil {
						t.Fatalf("publish conflicting chain: %v", err)
					}
				},
			},
			{
				name: "manifest_deleted_mid_build",
				mutate: func(t *testing.T, dir string, _ *Manifest) {
					if err := os.Remove(filepath.Join(dir, ManifestFile)); err != nil {
						t.Fatalf("remove manifest: %v", err)
					}
					loadedManifestCache.clear()
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				initialRows := makeTestEventLogRows(1, 5)
				if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
					&mutatingEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: initialRows}}, 1, 5, EventLogBuildOptions{Version: EventLogSegmentV5Version},
				); err != nil {
					t.Fatalf("initial build: %v", err)
				}
				initial, err := LoadProductionManifest(dir)
				if err != nil {
					t.Fatal(err)
				}
				initial.Generation = 5
				initial.HistoryStagingResetEpoch = 2
				initial.Chain = &idA
				if err := PublishManifest(dir, initial); err != nil {
					t.Fatal(err)
				}

				reader := &mutatingEventLogReader{
					eventLogRowsReader: eventLogRowsReader{rows: initialRows},
					onIterate: func() {
						tc.mutate(t, dir, initial)
					},
				}
				if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
					reader, 1, 5, EventLogBuildOptions{Version: EventLogSegmentV5Version},
				); err == nil {
					t.Fatalf("expected %s during reader build to fail closed", tc.name)
				}
			})
		}
	})

	t.Run("build_event_logs_and_derived_indexes_reject_narrower_replacement", func(t *testing.T) {
		dir := t.TempDir()
		chain := rawdb.NewMemoryChainDB()
		rawAddr := bytes.Repeat([]byte{0x75}, common.AddressLength-1)
		topic := common.Hash{0xd5}
		for blk := uint64(1); blk <= 10; blk++ {
			block, infos := coldBuilderEventLogBlock(t, blk, []*corepb.TransactionInfo_Log{{
				Address: rawAddr,
				Topics:  [][]byte{topic[:]},
				Data:    []byte{byte(blk)},
			}})
			if err := rawdb.WriteBlock(chain, block); err != nil {
				t.Fatalf("WriteBlock(%d): %v", blk, err)
			}
			if err := rawdb.WriteTransactionInfosByBlock(chain, blk, infos); err != nil {
				t.Fatalf("WriteTransactionInfosByBlock(%d): %v", blk, err)
			}
		}

		// Publish wider [1,10] event-log + index pair.
		wide, err := NewAggregator(dir).BuildEventLogsWithBuildOptions(chain, 1, 10, EventLogBuildOptions{Version: EventLogSegmentV4Version})
		if err != nil {
			t.Fatalf("initial [1,10] BuildEventLogsWithBuildOptions: %v", err)
		}
		if len(eventLogRefs(wide.Manifest)) != 1 || len(eventLogIndexRefs(wide.Manifest)) != 1 {
			t.Fatalf("unexpected initial wide manifest: %+v", wide.Manifest.Segments)
		}

		// Narrower [1,5] BuildEventLogsWithBuildOptions must fail closed.
		if _, err := NewAggregator(dir).BuildEventLogsWithBuildOptions(chain, 1, 5, EventLogBuildOptions{Version: EventLogSegmentV4Version}); err == nil {
			t.Fatal("expected BuildEventLogsWithBuildOptions([1,5]) over active [1,10] to fail closed")
		}

		// Narrower [1,5] BuildDerivedIndexes(EventLogs: true) must fail closed.
		if _, err := NewAggregator(dir).BuildDerivedIndexes(chain, 1, 5, AggregatorBuildDerivedOptions{
			EventLogs:       true,
			EventLogVersion: EventLogSegmentV4Version,
		}); err == nil {
			t.Fatal("expected BuildDerivedIndexes([1,5], EventLogs=true) over active [1,10] to fail closed")
		}

		// Direct Aggregator.Integrate with narrower [1,5] event-log/index pair must also fail closed.
		narrowRefs, err := buildEventLogPairFromChain(chain, dir, 1, 5, EventLogBuildOptions{Version: EventLogSegmentV4Version})
		if err != nil {
			t.Fatalf("buildEventLogPairFromChain([1,5]): %v", err)
		}
		if _, err := NewAggregator(dir).Integrate(0, 0, narrowRefs); err == nil {
			t.Fatal("expected direct Integrate([1,5]) over active [1,10] to fail closed")
		}

		// Verify [1,10] coverage remains completely intact.
		after, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if after.Generation != wide.Manifest.Generation || len(eventLogRefs(after)) != 1 || eventLogRefs(after)[0].ToTxNum != 10 {
			t.Fatalf("active [1,10] event-log coverage was altered: %+v", after.Segments)
		}
	})

	t.Run("equal_generation_retired_non_subset_adopts_disk", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x63)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
		refs3 := writeStorageRoutingTestSegment(t, dir, 3, 3, storageRoutingTestChange(3, owner, storageRoutingTestSlot(3), "v3"))

		retiredDiskA := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 100, ToTxNum: 100, Path: "history/disk-retired-a.seg", Size: 16, Checksum: checksumBytes([]byte("disk-a"))}
		retiredDiskB := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 101, ToTxNum: 101, Path: "history/disk-retired-b.seg", Size: 16, Checksum: checksumBytes([]byte("disk-b"))}
		retiredStaleOnly := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 102, ToTxNum: 102, Path: "history/stale-only.seg", Size: 16, Checksum: checksumBytes([]byte("stale"))}

		diskManifest := NewManifest(1, 2, append(append([]SegmentRef(nil), refs1...), refs2...))
		diskManifest.Generation = 4
		diskManifest.Retired = []SegmentRef{retiredDiskA, retiredDiskB}
		if err := PublishManifest(dir, diskManifest); err != nil {
			t.Fatal(err)
		}

		// Same generation, identical Segments, but old.Retired is NOT a subset of disk.Retired.
		staleOld := cloneManifest(diskManifest)
		staleOld.Retired = []SegmentRef{retiredStaleOnly}
		updated, err := NewAggregator(dir).integrateWithManifest(1, 3, refs3, staleOld)
		if err != nil {
			t.Fatalf("integrateWithManifest(equal-gen non-subset Retired): %v", err)
		}
		retiredPaths := make(map[string]bool, len(updated.Retired))
		for _, r := range updated.Retired {
			retiredPaths[r.Path] = true
		}
		if !retiredPaths[retiredDiskA.Path] || !retiredPaths[retiredDiskB.Path] || retiredPaths[retiredStaleOnly.Path] {
			t.Fatalf("equal-generation non-subset Retired did not adopt disk: got=%+v", updated.Retired)
		}
	})
}

func TestStorage11_PostRenameSyncFailureRequiresDurableSyncBeforeRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0x64)
	refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
	refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
	initialManifest := NewManifest(1, 2, append(append([]SegmentRef(nil), refs1...), refs2...))
	if err := PublishManifest(dir, initialManifest); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	hot, err := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer hot.Close()
	stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Close()
	identity := rawdb.HistoryStagingIdentity{Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{2}, TargetID: [32]byte{3}}
	staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := staging.Initialize(ctx); err != nil {
		t.Fatal(err)
	}

	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(abs)) })

	// Bind must also fail closed if manifest dir sync fails.
	errSyncInjected := errors.New("injected post-rename dir sync failure")
	if err := bindHistoryStagingColdRetentionWithSync(dir, staging, func(string) error { return errSyncInjected }); !errors.Is(err, errSyncInjected) {
		t.Fatalf("expected bindHistoryStagingColdRetentionWithSync to fail on dir sync error, got: %v", err)
	}
	binding, present := historyStagingRetentionFor(dir)
	if !present || binding.isReady() {
		t.Fatalf("expected binding present and ready=false after failed bind sync: present=%v ready=%v", present, binding != nil && binding.isReady())
	}

	// Succeed initial bind with real syncSnapshotDir.
	if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
		t.Fatalf("BindHistoryStagingColdRetention: %v", err)
	}
	if !binding.isReady() {
		t.Fatal("expected binding ready=true after initial bind")
	}

	// Execute real compaction where os.Rename succeeds and syncDir fails immediately after rename!
	_, err = compactHistoryDomainContextWithSync(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}, nil, func(string) error {
		return errSyncInjected
	})
	if !errors.Is(err, errSyncInjected) {
		t.Fatalf("expected post-rename sync failure from compaction, got: %v", err)
	}
	if binding.isReady() {
		t.Fatal("expected binding.ready=false after post-rename sync failure")
	}

	// Verify os.Rename actually made the merged G+1 manifest visible on disk.
	visible, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest after post-rename sync failure: %v", err)
	}
	if visible.Generation != initialManifest.Generation+1 || len(visible.Retired) == 0 {
		t.Fatalf("expected merged manifest on disk after post-rename sync failure: gen=%d retired=%d", visible.Generation, len(visible.Retired))
	}

	// Retired-file pruning MUST fail closed (and refuse to unlink inputs) while
	// binding.ready == false and manifest directory sync still fails!
	pruneRes, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, func(string) error { return errSyncInjected })
	if !errors.Is(err, errSyncInjected) || pruneRes == nil || !pruneRes.DeferredForStaging {
		t.Fatalf("expected retired prune to fail closed on dir sync error while unready: res=%+v err=%v", pruneRes, err)
	}
	if binding.isReady() {
		t.Fatal("retired prune restored binding.ready=true despite failed directory sync")
	}
	for _, ref := range refs1 {
		if _, statErr := os.Stat(filepath.Join(dir, ref.Path)); statErr != nil {
			t.Fatalf("retired input %q was unlinked before manifest durability was confirmed: %v", ref.Path, statErr)
		}
	}

	// Recovery MUST NOT restore readiness if directory sync still fails.
	if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, func(string) error { return errSyncInjected }); !errors.Is(err, errSyncInjected) {
		t.Fatalf("expected reconcileHistoryStagingColdDependenciesWithSync to fail on dir sync error, got: %v", err)
	}
	if binding.isReady() {
		t.Fatal("recovery restored binding.ready=true despite failed directory sync")
	}

	// Once directory sync succeeds, recovery confirms durability and restores readiness.
	if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, syncSnapshotDir); err != nil {
		t.Fatalf("reconcileHistoryStagingColdDependenciesWithSync(syncSnapshotDir): %v", err)
	}
	if !binding.isReady() {
		t.Fatal("expected binding.ready=true after durable recovery")
	}
}

func TestStorage11_BeginEvictPathBlocksAdmissionAcrossEvictToUnlinkWindow(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0x65)

	// Build real artifacts covering all 5 FD-caching sub-caches:
	// 1) History segment + 2) Accessor, 3) Account routing, 4) Storage & AuxKV routing, 5) EventLog.
	var histRefs []SegmentRef
	for tx := uint64(1); tx <= 2; tx++ {
		acctChange := &rawdb.StateDomainChange{
			BlockNum:   tx,
			BlockHash:  common.Hash{byte(tx)},
			TxNum:      tx,
			Seq:        0,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
			PrevExists: true,
			Prev:       []byte(fmt.Sprintf("acct-%d", tx)),
		}
		storChange := storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), fmt.Sprintf("slot-%d", tx))
		storChange.Seq = 1
		auxChange := &rawdb.StateDomainChange{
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
		}
		histRefs = append(histRefs, writeStorageRoutingTestSegment(t, dir, tx, tx, acctChange, storChange, auxChange)...)
	}
	evRef := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/window-race.evlog", 1, 16)
	allRefs := append(append([]SegmentRef(nil), histRefs...), evRef)
	if err := PublishManifest(dir, NewManifest(1, 2, allRefs)); err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}

	acctRef, acctBuilt, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 2, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, defaultAccountRoutingShardPolicy(), true)
	if err != nil || !acctBuilt {
		t.Fatalf("buildAccountHistoryRoutingWithPolicy: built=%v err=%v", acctBuilt, err)
	}
	storRef, storBuilt, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 2, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 2, targetRows: 1000, targetBytes: 1 << 20}, true)
	if err != nil || !storBuilt {
		t.Fatalf("buildStorageHistoryRoutingWithPolicy: built=%v err=%v", storBuilt, err)
	}
	auxRef, auxBuilt, err := buildAuxKVHistoryRoutingWithPolicy(ctx, dir, m, 2, hashedRoutingIdleDictionaryKeys, auxKVHistoryRoutingFamily.defaultPolicy(), true)
	if err != nil || !auxBuilt {
		t.Fatalf("buildAuxKVHistoryRoutingWithPolicy: built=%v err=%v", auxBuilt, err)
	}

	var segRef, accRef SegmentRef
	for _, r := range histRefs {
		switch r.Kind {
		case SegmentHistory:
			if segRef.Path == "" {
				segRef = r
			}
		case SegmentAccessor:
			if accRef.Path == "" {
				accRef = r
			}
		}
	}
	if segRef.Path == "" || accRef.Path == "" {
		t.Fatalf("missing history/accessor refs: %+v", histRefs)
	}

	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()

	// (a) Evict-before-open (file still exists between BeginEvictPath and os.Remove):
	// EVERY FD-caching acquire path must bypass LRU admission while retiring.
	t.Run("all_five_acquire_paths_bypass_cache_while_retiring", func(t *testing.T) {
		finishEv := beginEvictImmutableReadCachesForPath(dir, evRef.Path)
		seg, rel, err := cache.acquireEventLogSegment(dir, evRef)
		if err != nil {
			finishEv()
			t.Fatalf("acquireEventLogSegment: %v", err)
		}
		if st := cache.Stats(); st.EventLogOpenFDs != 0 {
			_ = rel()
			finishEv()
			t.Fatalf("retiring EventLog admitted to LRU: %+v", st)
		}
		_ = seg
		_ = rel()
		finishEv()

		finishAcct := beginEvictImmutableReadCachesForPath(dir, acctRef.Path)
		acctLookup, err := cache.acquireAccountRouting(ctx, dir, acctRef)
		if err != nil {
			finishAcct()
			t.Fatalf("acquireAccountRouting: %v", err)
		}
		if st := cache.Stats(); st.AccountOpenFDs != 0 {
			_ = acctLookup.Close()
			finishAcct()
			t.Fatalf("retiring AccountRouting admitted to LRU: %+v", st)
		}
		_ = acctLookup.Close()
		finishAcct()

		finishStor := beginEvictImmutableReadCachesForPath(dir, storRef.Path)
		storLookup, err := cache.acquireStorageRouting(ctx, dir, storRef)
		if err != nil {
			finishStor()
			t.Fatalf("acquireStorageRouting: %v", err)
		}
		if st := cache.Stats(); st.StorageOpenFDs != 0 {
			_ = storLookup.Close()
			finishStor()
			t.Fatalf("retiring StorageRouting admitted to LRU: %+v", st)
		}
		_ = storLookup.Close()
		finishStor()

		finishAux := beginEvictImmutableReadCachesForPath(dir, auxRef.Path)
		auxLookup, err := cache.acquireAuxKVRouting(ctx, dir, auxRef)
		if err != nil {
			finishAux()
			t.Fatalf("acquireAuxKVRouting: %v", err)
		}
		if st := cache.Stats(); st.AuxKVOpenFDs != 0 {
			_ = auxLookup.Close()
			finishAux()
			t.Fatalf("retiring AuxKVRouting admitted to LRU: %+v", st)
		}
		_ = auxLookup.Close()
		finishAux()

		finishSeg := beginEvictImmutableReadCachesForPath(dir, segRef.Path)
		hReader, _, _, err := cache.acquireHistorySegmentReader(ctx, dir, segRef)
		if err != nil {
			finishSeg()
			t.Fatalf("acquireHistorySegmentReader: %v", err)
		}
		if st := cache.Stats(); st.SegmentOpenFDs != 0 {
			_ = hReader.Close()
			finishSeg()
			t.Fatalf("retiring HistorySegment admitted to LRU: %+v", st)
		}
		_ = hReader.Close()
		finishSeg()

		finishAcc := beginEvictImmutableReadCachesForPath(dir, accRef.Path)
		aReader, _, _, err := cache.acquireAccessorReader(ctx, dir, accRef)
		if err != nil {
			finishAcc()
			t.Fatalf("acquireAccessorReader: %v", err)
		}
		if st := cache.Stats(); st.AccessorOpenFDs != 0 {
			_ = aReader.Close()
			finishAcc()
			t.Fatalf("retiring Accessor admitted to LRU: %+v", st)
		}
		_ = aReader.Close()
		finishAcc()

		cache.mu.Lock()
		leakedRetiring := len(cache.retiringPaths)
		cache.mu.Unlock()
		if leakedRetiring != 0 {
			t.Fatalf("retiringPaths refcount leaked: %d entries remain", leakedRetiring)
		}
	})

	// (b) Exact Codex R2/R3 race across ALL 5 FD-caching acquire paths: cleanup
	// calls beginEvict BEFORE reader starts, reader opens still-existing file,
	// cleanup unlinks (checking error!) + calls finish() BEFORE reader re-locks
	// c.mu. finish() bumps evictEpoch so LRU admission is STILL skipped!
	t.Run("evict_before_open_then_unlink_and_finish_during_open_all_five_paths", func(t *testing.T) {
		// 1) EventLog acquire path
		raceRef := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/evict-before-open.evlog", 1, 12)
		finishEv := beginEvictImmutableReadCachesForPath(dir, raceRef.Path)
		var removeErr error
		cache.openEventLogFn = func(d string, r SegmentRef) (*EventLogSegment, error) {
			seg, err := OpenEventLogSegment(d, r)
			if err != nil {
				return nil, err
			}
			removeErr = os.Remove(filepath.Join(d, r.Path))
			finishEv() // retiringPaths drops back to 0, but evictEpoch advances!
			return seg, nil
		}
		defer func() { cache.openEventLogFn = nil }()
		_, rel, err := cache.acquireEventLogSegment(dir, raceRef)
		if err != nil {
			t.Fatalf("acquireEventLogSegment: %v", err)
		}
		if removeErr != nil {
			_ = rel()
			t.Fatalf("os.Remove during EventLog open failed: %v", removeErr)
		}
		if st := cache.Stats(); st.EventLogOpenFDs != 0 || st.EventLogBytes != 0 {
			_ = rel()
			t.Fatalf("unlinked EventLog FD from eviction-to-unlink window was cached: %+v", st)
		}
		if err := rel(); err != nil {
			t.Fatalf("release uncached EventLog handle: %v", err)
		}

		// 2) AccountRouting, 3) StorageRouting, 4) AuxKVRouting, 5) HistorySegment & Accessor:
		// Use a fresh copy of each file so we can genuinely os.Remove it mid-open
		// (after os.Open succeeded, inside contextReaderAt.ReadAt) and call finish()
		// before acquire* re-locks c.mu.
		subDir := t.TempDir()
		subCache := newImmutableReadCache(subDir, DefaultImmutableReadCacheConfig())
		defer subCache.Close()

		var subHistRefs []SegmentRef
		for tx := uint64(1); tx <= 2; tx++ {
			acctChange := &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 0,
				FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, PrevExists: true, Prev: []byte("acct"),
			}
			storChange := storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), "slot")
			storChange.Seq = 1
			auxChange := &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 2,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
				Domain: kvdomains.ContractRuntimeState, Key: []byte("aux"), PrevExists: true, Prev: []byte("prev"),
			}
			subHistRefs = append(subHistRefs, writeStorageRoutingTestSegment(t, subDir, tx, tx, acctChange, storChange, auxChange)...)
		}
		if err := PublishManifest(subDir, NewManifest(1, 2, subHistRefs)); err != nil {
			t.Fatal(err)
		}
		subM, err := LoadProductionManifest(subDir)
		if err != nil {
			t.Fatal(err)
		}
		subAcctRef, ok, err := buildAccountHistoryRoutingWithPolicy(ctx, subDir, subM, 2, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, defaultAccountRoutingShardPolicy(), true)
		if err != nil || !ok {
			t.Fatalf("buildAccountHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}
		subStorRef, ok, err := buildStorageHistoryRoutingWithPolicy(ctx, subDir, subM, 2, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 2, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !ok {
			t.Fatalf("buildStorageHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}
		subAuxRef, ok, err := buildAuxKVHistoryRoutingWithPolicy(ctx, subDir, subM, 2, hashedRoutingIdleDictionaryKeys, auxKVHistoryRoutingFamily.defaultPolicy(), true)
		if err != nil || !ok {
			t.Fatalf("buildAuxKVHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}
		var subSegRef, subAccRef SegmentRef
		for _, r := range subHistRefs {
			if r.Kind == SegmentHistory && subSegRef.Path == "" {
				subSegRef = r
			}
			if r.Kind == SegmentAccessor && subAccRef.Path == "" {
				subAccRef = r
			}
		}

		// AccountRouting: Err() #1 in acquireAccountRouting, #2 in openAccountHistoryRouting
		// before os.Open, #3 inside contextReaderAt.ReadAt AFTER os.Open!
		finishAcct := beginEvictImmutableReadCachesForPath(subDir, subAcctRef.Path)
		var acctRmErr error
		acctCtx := &errCallbackContext{Context: context.Background(), triggerAt: 3, onTrigger: func() {
			acctRmErr = os.Remove(filepath.Join(subDir, subAcctRef.Path))
			finishAcct()
		}}
		acctL, err := subCache.acquireAccountRouting(acctCtx, subDir, subAcctRef)
		if err != nil || acctRmErr != nil || !acctCtx.fired.Load() {
			t.Fatalf("AccountRouting mid-open unlink: err=%v rmErr=%v fired=%v", err, acctRmErr, acctCtx.fired.Load())
		}
		if st := subCache.Stats(); st.AccountOpenFDs != 0 {
			_ = acctL.Close()
			t.Fatalf("unlinked AccountRouting FD cached: %+v", st)
		}
		_ = acctL.Close()

		// StorageRouting: Err() #3 is inside contextReaderAt.ReadAt AFTER os.Open.
		finishStor := beginEvictImmutableReadCachesForPath(subDir, subStorRef.Path)
		var storRmErr error
		storCtx := &errCallbackContext{Context: context.Background(), triggerAt: 3, onTrigger: func() {
			storRmErr = os.Remove(filepath.Join(subDir, subStorRef.Path))
			finishStor()
		}}
		storL, err := subCache.acquireStorageRouting(storCtx, subDir, subStorRef)
		if err != nil || storRmErr != nil || !storCtx.fired.Load() {
			t.Fatalf("StorageRouting mid-open unlink: err=%v rmErr=%v fired=%v", err, storRmErr, storCtx.fired.Load())
		}
		if st := subCache.Stats(); st.StorageOpenFDs != 0 {
			_ = storL.Close()
			t.Fatalf("unlinked StorageRouting FD cached: %+v", st)
		}
		_ = storL.Close()

		// AuxKVRouting: Err() #3 is inside contextReaderAt.ReadAt AFTER os.Open.
		finishAux := beginEvictImmutableReadCachesForPath(subDir, subAuxRef.Path)
		var auxRmErr error
		auxCtx := &errCallbackContext{Context: context.Background(), triggerAt: 3, onTrigger: func() {
			auxRmErr = os.Remove(filepath.Join(subDir, subAuxRef.Path))
			finishAux()
		}}
		auxL, err := subCache.acquireAuxKVRouting(auxCtx, subDir, subAuxRef)
		if err != nil || auxRmErr != nil || !auxCtx.fired.Load() {
			t.Fatalf("AuxKVRouting mid-open unlink: err=%v rmErr=%v fired=%v", err, auxRmErr, auxCtx.fired.Load())
		}
		if st := subCache.Stats(); st.AuxKVOpenFDs != 0 {
			_ = auxL.Close()
			t.Fatalf("unlinked AuxKVRouting FD cached: %+v", st)
		}
		_ = auxL.Close()

		// HistorySegment: Err() #1 in acquireHistorySegmentReader, #2 inside contextReaderAt.ReadAt AFTER os.Open.
		finishSeg := beginEvictImmutableReadCachesForPath(subDir, subSegRef.Path)
		var segRmErr error
		segCtx := &errCallbackContext{Context: context.Background(), triggerAt: 2, onTrigger: func() {
			segRmErr = os.Remove(filepath.Join(subDir, subSegRef.Path))
			finishSeg()
		}}
		hR, _, _, err := subCache.acquireHistorySegmentReader(segCtx, subDir, subSegRef)
		if err != nil || segRmErr != nil || !segCtx.fired.Load() {
			t.Fatalf("HistorySegment mid-open unlink: err=%v rmErr=%v fired=%v", err, segRmErr, segCtx.fired.Load())
		}
		if st := subCache.Stats(); st.SegmentOpenFDs != 0 {
			_ = hR.Close()
			t.Fatalf("unlinked HistorySegment FD cached: %+v", st)
		}
		_ = hR.Close()

		// Accessor: Err() #1 in acquireAccessorReader, #2 inside contextReaderAt.ReadAt AFTER os.Open.
		finishAcc := beginEvictImmutableReadCachesForPath(subDir, subAccRef.Path)
		var accRmErr error
		accCtx := &errCallbackContext{Context: context.Background(), triggerAt: 2, onTrigger: func() {
			accRmErr = os.Remove(filepath.Join(subDir, subAccRef.Path))
			finishAcc()
		}}
		aR, _, _, err := subCache.acquireAccessorReader(accCtx, subDir, subAccRef)
		if err != nil || accRmErr != nil || !accCtx.fired.Load() {
			t.Fatalf("Accessor mid-open unlink: err=%v rmErr=%v fired=%v", err, accRmErr, accCtx.fired.Load())
		}
		if st := subCache.Stats(); st.AccessorOpenFDs != 0 {
			_ = aR.Close()
			t.Fatalf("unlinked Accessor FD cached: %+v", st)
		}
		_ = aR.Close()
	})

	// (e) Relative vs absolute directory paths must resolve to the same registry key,
	// closed caches must not accumulate stale retiringPaths, and metadata routing
	// admission must validate eviction epoch.
	t.Run("relative_vs_absolute_registry_closed_cache_and_metadata_epoch", func(t *testing.T) {
		absDir := t.TempDir()
		wd, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		relDir, err := filepath.Rel(wd, absDir)
		if err != nil {
			t.Skipf("cannot form relative path from %s to %s: %v", wd, absDir, err)
		}
		relRef := buildTestEventLogV5SegmentWithData(t, absDir, "event-logs/rel-abs.evlog", 1, 8)
		relCache := newImmutableReadCache(relDir, DefaultImmutableReadCacheConfig())
		defer relCache.Close()

		// Populate via relative cache, then evict via absolute directory path.
		_, relClose, err := relCache.acquireEventLogSegment(relDir, relRef)
		if err != nil {
			t.Fatalf("acquireEventLogSegment(relDir): %v", err)
		}
		_ = relClose()
		if st := relCache.Stats(); st.EventLogOpenFDs != 1 {
			t.Fatalf("expected 1 cached FD, got %+v", st)
		}
		finishAbs := beginEvictImmutableReadCachesForPath(absDir, relRef.Path)
		if st := relCache.Stats(); st.EventLogOpenFDs != 0 {
			finishAbs()
			t.Fatalf("absolute-path eviction missed relative-path cache: %+v", st)
		}
		// While absolute path is retiring, relative cache must bypass admission.
		_, relClose2, err := relCache.acquireEventLogSegment(relDir, relRef)
		if err != nil {
			finishAbs()
			t.Fatalf("acquireEventLogSegment while retiring: %v", err)
		}
		if st := relCache.Stats(); st.EventLogOpenFDs != 0 {
			_ = relClose2()
			finishAbs()
			t.Fatalf("relative cache admitted path retiring under absolute dir: %+v", st)
		}
		_ = relClose2()
		finishAbs()

		// Closed cache must ignore beginEvictPath without leaking retiringPaths.
		closedCache := newImmutableReadCache(absDir, DefaultImmutableReadCacheConfig())
		if err := closedCache.Close(); err != nil {
			t.Fatal(err)
		}
		closedCache.beginEvictPath(relRef.Path)
		closedCache.mu.Lock()
		closedRetiring := len(closedCache.retiringPaths)
		closedCache.mu.Unlock()
		if closedRetiring != 0 {
			t.Fatalf("beginEvictPath left %d stale retiringPaths on closed cache", closedRetiring)
		}

		// Metadata routing putMetadataRouting must reject stale openEpoch after EvictPath/PruneToManifest.
		metaRef := SegmentRef{
			Dataset:  SegmentDatasetStateDomainChange,
			Kind:     SegmentMetadataHistoryRouting,
			Path:     "history/meta-epoch-test.route",
			Size:     128,
			Checksum: checksumBytes([]byte("meta-epoch")),
		}
		_, openEpoch, hit := relCache.getMetadataRouting(metaRef)
		if hit {
			t.Fatal("unexpected metadata hit")
		}
		finishMeta := relCache.BeginEvictPath(metaRef.Path)
		finishMeta() // retiringPaths back to 0, evictEpoch advanced!
		relCache.putMetadataRouting(metaRef, map[[32]byte]metadataSourceFilter{}, openEpoch)
		if st := relCache.Stats(); st.MetadataEntries != 0 {
			t.Fatalf("stale-epoch metadata page entered cache: %+v", st)
		}
		// Fresh epoch succeeds.
		freshEpoch := relCache.currentEvictEpoch()
		relCache.putMetadataRouting(metaRef, map[[32]byte]metadataSourceFilter{}, freshEpoch)
		if st := relCache.Stats(); st.MetadataEntries != 1 {
			t.Fatalf("fresh-epoch metadata page was not cached: %+v", st)
		}
		// PruneToManifest advances epoch and blocks stale-epoch re-admission.
		staleBeforePrune := relCache.currentEvictEpoch()
		relCache.PruneToManifest(NewManifest(0, 0, nil))
		relCache.putMetadataRouting(metaRef, map[[32]byte]metadataSourceFilter{}, staleBeforePrune)
		if st := relCache.Stats(); st.MetadataEntries != 0 {
			t.Fatalf("post-PruneToManifest stale metadata page entered cache: %+v", st)
		}
	})

	// (c) PruneToManifest during an in-flight open must also bump evictEpoch and skip caching.
	t.Run("prune_to_manifest_during_open_skips_caching", func(t *testing.T) {
		pruneRef := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/prune-during-open.evlog", 1, 12)
		cache.openEventLogFn = func(d string, r SegmentRef) (*EventLogSegment, error) {
			seg, err := OpenEventLogSegment(d, r)
			if err != nil {
				return nil, err
			}
			cache.PruneToManifest(NewManifest(0, 0, nil))
			return seg, nil
		}
		defer func() { cache.openEventLogFn = nil }()

		_, rel, err := cache.acquireEventLogSegment(dir, pruneRef)
		if err != nil {
			t.Fatalf("acquireEventLogSegment: %v", err)
		}
		if st := cache.Stats(); st.EventLogOpenFDs != 0 {
			_ = rel()
			t.Fatalf("segment pruned during open was cached: %+v", st)
		}
		_ = rel()
	})

	// (d) A new ImmutableReadCache created mid-retire must inherit retiringPaths and
	// resume normal caching after finish() completes.
	t.Run("new_cache_registered_mid_retire_inherits_retiring_state", func(t *testing.T) {
		midRef := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/mid-retire.evlog", 1, 12)
		finishEv := beginEvictImmutableReadCachesForPath(dir, midRef.Path)
		lateCache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer lateCache.Close()

		_, rel1, err := lateCache.acquireEventLogSegment(dir, midRef)
		if err != nil {
			finishEv()
			t.Fatalf("acquireEventLogSegment(mid-retire): %v", err)
		}
		if st := lateCache.Stats(); st.EventLogOpenFDs != 0 {
			_ = rel1()
			finishEv()
			t.Fatalf("late cache admitted retiring path: %+v", st)
		}
		_ = rel1()
		finishEv()

		// Once retirement finishes (e.g., if file remains or test didn't unlink), caching resumes.
		_, rel2, err := lateCache.acquireEventLogSegment(dir, midRef)
		if err != nil {
			t.Fatalf("acquireEventLogSegment(post-retire): %v", err)
		}
		if st := lateCache.Stats(); st.EventLogOpenFDs != 1 {
			_ = rel2()
			t.Fatalf("expected late cache to resume caching after finish(), got: %+v", st)
		}
		_ = rel2()
	})
}

func TestStorage16_EventLogIteratePanicUnblocksBlockedParallelProducers(t *testing.T) {
	dir := t.TempDir()
	// 6 segments × 1,000 rows each (> 64*4 = 256 rows channel buffer per worker)
	// guarantees all 4 parallel producers saturate channel buffers and park inside flushBatch.
	const segCount = 6
	const rowsPerSeg = 1000
	const wantPanic = "panic-while-4-producers-blocked"
	refs := make([]SegmentRef, segCount)
	for i := 0; i < segCount; i++ {
		base := uint64(i*rowsPerSeg + 1)
		refs[i] = buildTestEventLogV5SegmentWithData(t, dir, fmt.Sprintf("event-logs/blocked-panic-%d.evlog", i), base, rowsPerSeg)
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

	countBlockedWorkers := func() (blocked, total int) {
		buf := make([]byte, 256<<10)
		n := runtime.Stack(buf, true)
		for _, g := range bytes.Split(buf[:n], []byte("\n\n")) {
			if !bytes.Contains(g, []byte("iterateEventLogRefs")) {
				continue
			}
			total++
			if bytes.Contains(g, []byte("[select]")) || bytes.Contains(g, []byte("[chan send]")) {
				blocked++
			}
		}
		return blocked, total
	}

	var seen int
	var observedBlocked int
	var panicked any
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { panicked = recover() }()
		_ = mgr.iterateEventLogRefs(refs, 1, segCount*rowsPerSeg, EventLogFilter{}, true, func(EventLog) (bool, error) {
			seen++
			if seen == 1 {
				// Deterministically wait until all 4 worker goroutines fill their
				// 4-chunk channels and block on select/chan-send inside flushBatch.
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					blocked, _ := countBlockedWorkers()
					if blocked >= eventLogParallelSegmentWorkers {
						observedBlocked = blocked
						break
					}
					runtime.Gosched()
				}
				panic(wantPanic)
			}
			return true, nil
		})
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("iterateEventLogRefs hung after callback panic with blocked parallel producers")
	}
	if panicked != wantPanic {
		t.Fatalf("panicked = %v, want %q", panicked, wantPanic)
	}
	if observedBlocked < eventLogParallelSegmentWorkers {
		t.Fatalf("expected all %d workers blocked in flushBatch before panic, observed %d", eventLogParallelSegmentWorkers, observedBlocked)
	}

	// Evicting all segments must release every FD immediately (0 pinned retired refs).
	for _, ref := range refs {
		cache.EvictPath(ref.Path)
	}
	st := cache.Stats()
	if st.EventLogOpenFDs != 0 || st.EventLogRetiredFDs != 0 || st.EventLogRetiredBytes != 0 {
		t.Fatalf("blocked producer panic leaked EventLog refs/FDs: stats=%+v", st)
	}

	// Because iterateEventLogRefs defers wg.Wait(), ZERO iterateEventLogRefs
	// goroutines may remain after panic unwinds.
	if _, remaining := countBlockedWorkers(); remaining != 0 {
		t.Fatalf("leaked %d iterateEventLogRefs goroutines after panic", remaining)
	}
}

func TestStorage20_TwoListUnionBoundedAndSparseRangePostingsCompacted(t *testing.T) {
	t.Run("two_list_union_respects_maxCap", func(t *testing.T) {
		// Exact Codex example: [1,2] U [1,2] with maxCap=2 must have len=2, cap=2 (not 4).
		outSmall := unionManySortedUint64Bounded([][]uint64{{1, 2}, {1, 2}}, 2)
		if !reflect.DeepEqual(outSmall, []uint64{1, 2}) || cap(outSmall) != 2 {
			t.Fatalf("two-list bounded union = %v (cap=%d), want [1 2] (cap=2)", outSmall, cap(outSmall))
		}

		// Larger 2-list identical overlap: cap must not exceed maxCap.
		base := make([]uint64, 1000)
		for i := range base {
			base[i] = uint64(i * 2)
		}
		outLarge := unionManySortedUint64Bounded([][]uint64{base, base}, 1000)
		if !reflect.DeepEqual(outLarge, base) || cap(outLarge) > 1000 {
			t.Fatalf("two-list bounded large union len=%d cap=%d, want len=1000 cap<=1000", len(outLarge), cap(outLarge))
		}
	})

	t.Run("sparse_range_postings_compacted_across_v4_v5_v6_decoders", func(t *testing.T) {
		// Build a 2,500-row segment where hotTopic appears in 2,000 rows outside
		// [1000, 2000) and ONLY 1 row inside [1000, 2000).
		const totalRows = 2500
		addr := common.BytesToAddress(eventLogTestAddress(0x77))
		rawAddr := eventLogV3PayloadAddress(addr)
		hotTopic := common.Hash{0xee, 0x01}
		otherTopic := common.Hash{0xee, 0x02}
		rows := make([]EventLog, totalRows)
		for i := 0; i < totalRows; i++ {
			var txHash, blockHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
			binary.BigEndian.PutUint64(blockHash[24:], uint64(i+1))
			topic := otherTopic
			if i < 1000 || i >= 2000 || i == 1500 {
				topic = hotTopic
			}
			rows[i] = EventLog{
				BlockNum:  uint64(i + 1),
				TxIndex:   0,
				LogIndex:  0,
				TxHash:    txHash,
				BlockHash: blockHash,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: rawAddr,
					Topics:  [][]byte{topic[:]},
					Data:    []byte{byte(i)},
				},
			}
		}

		builders := []struct {
			name  string
			build func(dir, rel string) (SegmentRef, error)
		}{
			{
				name: "V4",
				build: func(dir, rel string) (SegmentRef, error) {
					return BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: rows}, dir, rel, 1, totalRows)
				},
			},
			{
				name: "V5",
				build: func(dir, rel string) (SegmentRef, error) {
					return BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, rel, 1, totalRows)
				},
			},
			{
				name: "V6",
				build: func(dir, rel string) (SegmentRef, error) {
					return BuildEventLogV6SegmentFromReader(eventLogRowsReader{rows: rows}, dir, rel, 1, totalRows)
				},
			},
		}

		for _, b := range builders {
			t.Run(b.name, func(t *testing.T) {
				dir := t.TempDir()
				ref, err := b.build(dir, fmt.Sprintf("event-logs/sparse-%s.evlog", b.name))
				if err != nil {
					t.Fatalf("build %s: %v", b.name, err)
				}
				seg, err := OpenEventLogSegment(dir, ref)
				if err != nil {
					t.Fatalf("open %s: %v", b.name, err)
				}
				defer seg.Close()

				matched, err := readEventLogV3LookupRowsInRange(
					seg.file,
					seg.v3.header.topicIndexOffset,
					seg.v3.header.topicIndexLength,
					seg.size,
					eventLogTopicLookupKeySize,
					eventLogTopicLookupKey(0, hotTopic),
					seg.header.rowCount,
					1000,
					2000,
				)
				if err != nil {
					t.Fatalf("readEventLogV3LookupRowsInRange(%s): %v", b.name, err)
				}
				if !reflect.DeepEqual(matched, []uint64{1500}) {
					t.Fatalf("%s matched rows = %v, want [1500]", b.name, matched)
				}
				if cap(matched) > 16 {
					t.Fatalf("%s sparse posting slice was not compacted: len=%d cap=%d (want cap <= 16, not window/postingCount)", b.name, len(matched), cap(matched))
				}
			})
		}
	})

	t.Run("v6_big_posting_chunk_sparse_range_compacted", func(t *testing.T) {
		// Exceed eventLogLookupV5BigThreshold (4096): put hotTopic in 4,500 rows
		// outside [2000, 3000) and ONLY 1 row inside [2000, 3000) so V6 encodes
		// it as eventLogLookupV5TagBig (chunked postings).
		const totalRows = 5500
		addr := common.BytesToAddress(eventLogTestAddress(0x78))
		rawAddr := eventLogV3PayloadAddress(addr)
		hotTopic := common.Hash{0xef, 0x01}
		otherTopic := common.Hash{0xef, 0x02}
		rows := make([]EventLog, totalRows)
		for i := 0; i < totalRows; i++ {
			var txHash, blockHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
			binary.BigEndian.PutUint64(blockHash[24:], uint64(i+1))
			topic := otherTopic
			if i < 2000 || i >= 3000 || i == 2500 {
				topic = hotTopic
			}
			rows[i] = EventLog{
				BlockNum: uint64(i + 1), TxIndex: 0, LogIndex: 0,
				TxHash: txHash, BlockHash: blockHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: rawAddr,
					Topics:  [][]byte{topic[:]},
					Data:    []byte{byte(i)},
				},
			}
		}
		dir := t.TempDir()
		ref, err := BuildEventLogV6SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "event-logs/sparse-v6-big.evlog", 1, totalRows)
		if err != nil {
			t.Fatalf("BuildEventLogV6SegmentFromReader: %v", err)
		}
		seg, err := OpenEventLogSegment(dir, ref)
		if err != nil {
			t.Fatalf("OpenEventLogSegment: %v", err)
		}
		defer seg.Close()

		matched, err := readEventLogV3LookupRowsInRange(
			seg.file,
			seg.v3.header.topicIndexOffset,
			seg.v3.header.topicIndexLength,
			seg.size,
			eventLogTopicLookupKeySize,
			eventLogTopicLookupKey(0, hotTopic),
			seg.header.rowCount,
			2000,
			3000,
		)
		if err != nil {
			t.Fatalf("readEventLogV3LookupRowsInRange(V6 big): %v", err)
		}
		if !reflect.DeepEqual(matched, []uint64{2500}) {
			t.Fatalf("V6 big matched rows = %v, want [2500]", matched)
		}
		if cap(matched) > 16 {
			t.Fatalf("V6 big sparse posting slice was not compacted: len=%d cap=%d", len(matched), cap(matched))
		}
	})

	t.Run("dense_overlapping_v2_index_bounded_batch_union", func(t *testing.T) {
		// Unit verification of balanced size-tiered accumulator on 64 INDEPENDENTLY
		// ALLOCATED 100k overlapping lists: total retained elements across pending
		// and tiers never exceed 100,000 (1 deduplicated run, NOT 64 × 100k),
		// and final merged result respects maxCap.
		const nElems = 100000
		acc := eventLogPostingUnionAccumulator{maxCap: nElems}
		for i := 0; i < 64; i++ {
			list := make([]uint64, nElems)
			for j := range list {
				list[j] = uint64(j + 1)
			}
			acc.add(list)
			retainedElems := acc.pendingLen
			for _, tier := range acc.tiers {
				retainedElems += len(tier)
			}
			if retainedElems > nElems {
				t.Fatalf("step %d retained %d elements across pending/tiers, want <= %d", i, retainedElems, nElems)
			}
		}
		merged := acc.finish()
		if len(merged) != nElems || cap(merged) > nElems || merged[0] != 1 || merged[nElems-1] != nElems {
			t.Fatalf("dense accumulator result len=%d cap=%d, want len=%d cap<=%d", len(merged), cap(merged), nElems, nElems)
		}

		// Disjoint 64 × 65,536 = 4,194,304 unique elements (32 MiB output):
		// Balanced size-tiered merging must avoid Θ(K²L) quadratic copying
		// (~192 MiB O(N log K) total merge allocs vs 1,039.5 MiB quadratic).
		const kDisjoint = 64
		const perList = 65536
		disjointInputs := make([][]uint64, kDisjoint)
		for i := 0; i < kDisjoint; i++ {
			list := make([]uint64, perList)
			base := uint64(i * perList)
			for j := 0; j < perList; j++ {
				list[j] = base + uint64(j)
			}
			disjointInputs[i] = list
		}
		var beforeStats, afterStats runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&beforeStats)
		disjointAcc := eventLogPostingUnionAccumulator{maxCap: kDisjoint * perList}
		for _, list := range disjointInputs {
			disjointAcc.add(list)
		}
		disjointOut := disjointAcc.finish()
		runtime.ReadMemStats(&afterStats)
		allocDelta := afterStats.TotalAlloc - beforeStats.TotalAlloc
		if len(disjointOut) != kDisjoint*perList || cap(disjointOut) > kDisjoint*perList {
			t.Fatalf("disjoint union len=%d cap=%d, want len=%d cap<=%d", len(disjointOut), cap(disjointOut), kDisjoint*perList, kDisjoint*perList)
		}
		if disjointOut[0] != 0 || disjointOut[len(disjointOut)-1] != kDisjoint*perList-1 {
			t.Fatalf("disjoint union endpoints = [%d..%d]", disjointOut[0], disjointOut[len(disjointOut)-1])
		}
		// Quadratic flat folding allocates ~1,039.5 MiB; O(N log K) balanced tiers allocates ~192 MiB.
		const maxSubQuadraticBytes = 350 << 20
		if allocDelta > maxSubQuadraticBytes {
			t.Fatalf("disjoint 64x65536 union allocated %.1f MiB (> %d MiB sub-quadratic bound)", float64(allocDelta)/(1<<20), maxSubQuadraticBytes>>20)
		}

		// End-to-end production V5 candidate lookup with 32 disjoint topics.
		disjointDir := t.TempDir()
		dAddr := common.BytesToAddress(eventLogTestAddress(0x7a))
		dRawAddr := eventLogV3PayloadAddress(dAddr)
		dTopics := make([]common.Hash, 32)
		dRows := make([]EventLog, 0, 32*10)
		for ti := range dTopics {
			binary.BigEndian.PutUint64(dTopics[ti][24:], uint64(0xa000+ti))
			for j := 0; j < 10; j++ {
				rowIdx := uint64(ti*10 + j)
				var txH, blkH common.Hash
				binary.BigEndian.PutUint64(txH[24:], rowIdx+1)
				binary.BigEndian.PutUint64(blkH[24:], rowIdx+1)
				dRows = append(dRows, EventLog{
					BlockNum: rowIdx + 1, TxIndex: 0, LogIndex: 0,
					TxHash: txH, BlockHash: blkH, Address: dAddr,
					Log: &corepb.TransactionInfo_Log{Address: dRawAddr, Topics: [][]byte{dTopics[ti][:]}},
				})
			}
		}
		dRef, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: dRows}, disjointDir, "event-logs/disjoint-32topics.evlog", 1, 320)
		if err != nil {
			t.Fatalf("build disjoint 32-topic segment: %v", err)
		}
		dSeg, err := OpenEventLogSegment(disjointDir, dRef)
		if err != nil {
			t.Fatalf("open disjoint segment: %v", err)
		}
		defer dSeg.Close()
		gotDisjoint, have, err := dSeg.lookupEventLogV3CandidateRowsInRange(EventLogFilter{Topics: [][]common.Hash{dTopics}}, 0, dSeg.header.rowCount)
		if err != nil || !have || len(gotDisjoint) != 320 || gotDisjoint[0] != 0 || gotDisjoint[319] != 319 {
			t.Fatalf("disjoint 32-topic lookup len=%d have=%v err=%v", len(gotDisjoint), have, err)
		}

		// End-to-end V2 global EventLogIndexSegment with 32 distinct topics all
		// matching across 12 source segments.
		dir := t.TempDir()
		addr := common.BytesToAddress(eventLogTestAddress(0x79))
		rawAddr := eventLogV3PayloadAddress(addr)
		topics := make([]common.Hash, 32)
		for i := range topics {
			binary.BigEndian.PutUint64(topics[i][24:], uint64(0x9000+i))
		}
		eventRefs := make([]SegmentRef, 0, 12)
		wantStarts := make([]uint64, 0, 12)
		for s := uint64(0); s < 12; s++ {
			blk := s*10 + 1
			wantStarts = append(wantStarts, blk)
			segRows := make([]EventLog, 0, len(topics))
			for ti, topic := range topics {
				var txHash, blockHash common.Hash
				binary.BigEndian.PutUint64(txHash[24:], blk*100+uint64(ti))
				binary.BigEndian.PutUint64(blockHash[24:], blk)
				segRows = append(segRows, EventLog{
					BlockNum: blk, TxIndex: uint64(ti), LogIndex: 0,
					TxHash: txHash, BlockHash: blockHash, Address: addr,
					Log: &corepb.TransactionInfo_Log{Address: rawAddr, Topics: [][]byte{topic[:]}},
				})
			}
			ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: segRows}, dir, EventLogSegmentPath(blk, blk+9), blk, blk+9)
			if err != nil {
				t.Fatalf("build event segment %d: %v", s, err)
			}
			eventRefs = append(eventRefs, ref)
		}
		idxRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, eventRefs, EventLogIndexSegmentPath(1, 120))
		if err != nil {
			t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
		}
		idxSeg, err := OpenEventLogIndexSegment(dir, idxRef)
		if err != nil {
			t.Fatalf("OpenEventLogIndexSegment: %v", err)
		}
		defer idxSeg.Close()

		gotStarts, indexed, err := idxSeg.CandidateSegmentStarts(EventLogFilter{Topics: [][]common.Hash{topics}})
		if err != nil || !indexed || !reflect.DeepEqual(gotStarts, wantStarts) {
			t.Fatalf("V2 index dense multi-topic lookup = %v (indexed=%v err=%v), want %v", gotStarts, indexed, err, wantStarts)
		}
	})
}

type errCallbackContext struct {
	context.Context
	triggerAt int32
	calls     atomic.Int32
	fired     atomic.Bool
	onTrigger func()
}

func (c *errCallbackContext) Err() error {
	if c.calls.Add(1) == c.triggerAt && c.fired.CompareAndSwap(false, true) && c.onTrigger != nil {
		c.onTrigger()
	}
	return c.Context.Err()
}

func TestStorage12_Round3_ColdBuilderAndMigrateEndToEnd(t *testing.T) {
	t.Run("migrate_v4_end_to_end_preserves_event_only_visibility_and_rejects_deleted_manifest", func(t *testing.T) {
		buildV2Fixture := func(t *testing.T) string {
			t.Helper()
			dir := t.TempDir()
			if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
				&mutatingEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: makeTestEventLogRows(1, 2)}},
				1, 2, EventLogBuildOptions{Version: EventLogSegmentVersion},
			); err != nil {
				t.Fatalf("build V2 [1,2]: %v", err)
			}
			if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
				&mutatingEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: makeTestEventLogRows(3, 4)}},
				3, 4, EventLogBuildOptions{Version: EventLogSegmentVersion},
			); err != nil {
				t.Fatalf("build V2 [3,4]: %v", err)
			}
			before, err := LoadProductionManifest(dir)
			if err != nil {
				t.Fatal(err)
			}
			if before.VisibleTxStart != 0 || before.VisibleTxEnd != 0 {
				t.Fatalf("expected event-only manifest with (0,0) state visibility, got (%d,%d)", before.VisibleTxStart, before.VisibleTxEnd)
			}
			return dir
		}

		// (a) End-to-end MigrateEventLogsV4 on event-only manifest must preserve (0,0) state visibility.
		dirVis := buildV2Fixture(t)
		res, err := MigrateEventLogsV4(dirVis, EventLogV4MigrationOptions{FromBlock: 1, Merge: 2, Publish: true})
		if err != nil {
			t.Fatalf("MigrateEventLogsV4: %v", err)
		}
		if !res.Published {
			t.Fatal("expected MigrateEventLogsV4 to publish")
		}
		after, err := LoadProductionManifest(dirVis)
		if err != nil {
			t.Fatal(err)
		}
		if after.VisibleTxStart != 0 || after.VisibleTxEnd != 0 {
			t.Fatalf("MigrateEventLogsV4 fabricated state visibility (%d,%d) on event-only manifest", after.VisibleTxStart, after.VisibleTxEnd)
		}

		// (b) End-to-end MigrateEventLogsV4 when manifest.json disappears during build
		// must fail closed with ENOENT and NOT resurrect manifest.json.
		dirDel := buildV2Fixture(t)
		type migOut struct {
			res *EventLogV4MigrationResult
			err error
		}
		doneCh := make(chan migOut, 1)
		beforePublishReached := make(chan struct{})
		releaseBeforePublish := make(chan struct{})
		releaseBeforePublishOnce := sync.OnceFunc(func() { close(releaseBeforePublish) })
		defer releaseBeforePublishOnce()
		prevMigHook := testBeforeMigrateV4PublishHook
		testBeforeMigrateV4PublishHook = func(d string) {
			if canonicalSnapshotPath(d) == canonicalSnapshotPath(dirDel) {
				close(beforePublishReached)
				<-releaseBeforePublish
			}
		}
		defer func() { testBeforeMigrateV4PublishHook = prevMigHook }()

		go func() {
			r, e := MigrateEventLogsV4(dirDel, EventLogV4MigrationOptions{FromBlock: 1, Merge: 2, Publish: true})
			doneCh <- migOut{res: r, err: e}
		}()

		// Wait until MigrateEventLogsV4 finishes building and inspecting the [1,4]
		// V4 outputs and pauses immediately before integrateWithManifestValidated.
		select {
		case <-beforePublishReached:
		case out := <-doneCh:
			t.Fatalf("MigrateEventLogsV4 returned early before publish hook: res=%+v err=%v", out.res, out.err)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for MigrateEventLogsV4 to reach publish hook")
		}
		manifestPublicationMu.Lock()
		if err := os.Remove(filepath.Join(dirDel, ManifestFile)); err != nil {
			manifestPublicationMu.Unlock()
			t.Fatalf("remove manifest.json mid-migration: %v", err)
		}
		loadedManifestCache.clear()
		manifestPublicationMu.Unlock()
		releaseBeforePublishOnce()

		var out migOut
		select {
		case out = <-doneCh:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for MigrateEventLogsV4 to finish after unlock")
		}
		if out.err == nil || !errors.Is(out.err, os.ErrNotExist) {
			t.Fatalf("expected MigrateEventLogsV4 to fail closed with ENOENT after manifest deletion, got res=%+v err=%v", out.res, out.err)
		}
		if _, statErr := os.Stat(filepath.Join(dirDel, ManifestFile)); !os.IsNotExist(statErr) {
			t.Fatalf("MigrateEventLogsV4 resurrected deleted manifest.json: statErr=%v", statErr)
		}
	})

	t.Run("cold_builder_retired_sweep_validated_rejects_deleted_manifest_and_narrow_event_rewrite", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
			t.Fatal(err)
		}
		// (a) nil-baseline first publication succeeds.
		runner := &Runner{cfg: Config{Dir: dir}}
		agg := NewAggregator(dir)
		ref1 := retiredMetadataTestRef("latest/first.json", 10)
		m1, _, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 10, []SegmentRef{ref1}, nil, nil)
		if err != nil || m1.Generation != 1 {
			t.Fatalf("first nil-baseline validated sweep failed: m=%+v err=%v", m1, err)
		}

		// (b) Existing manifest with absent retired ref trims retired metadata when disk matches.
		withRetired := cloneManifest(m1)
		withRetired.Retired = []SegmentRef{retiredMetadataTestRef("latest/missing-old.json", 5)}
		if err := PublishManifest(dir, withRetired); err != nil {
			t.Fatal(err)
		}
		diskBefore, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		ref2 := retiredMetadataTestRef("latest/second.json", 20)
		m2, sweep2, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 20, []SegmentRef{ref2}, diskBefore, nil)
		if err != nil {
			t.Fatalf("validated sweep with retired trim failed: %v", err)
		}
		if sweep2.Removed != 1 || len(m2.Retired) != 0 {
			t.Fatalf("validated sweep did not preserve trimmed retired metadata: sweep=%+v retired=%+v", sweep2, m2.Retired)
		}

		// (c) Deleting manifest.json when old != nil MUST fail closed with ENOENT and NOT resurrect.
		if err := os.Remove(filepath.Join(dir, ManifestFile)); err != nil {
			t.Fatal(err)
		}
		loadedManifestCache.clear()
		ref3 := retiredMetadataTestRef("latest/third.json", 30)
		if _, _, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 30, []SegmentRef{ref3}, m2, nil); err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected ENOENT when manifest deleted before normal cold-builder publish, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, ManifestFile)); !os.IsNotExist(statErr) {
			t.Fatalf("normal cold-builder publish resurrected deleted manifest.json: statErr=%v", statErr)
		}

		// (d) Event-log range callback rejects crossing active SegmentEventLogIndex [1,10]
		// even when incoming refs contain ONLY SegmentEventLog [1,5] covering active
		// SegmentEventLog [1,5] (proving validateEventLogRewriteTarget callback itself
		// rejects it rather than being masked by validateEventLogCoveragePreserved).
		evDir := t.TempDir()
		ref15, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: makeTestEventLogRows(1, 5)}, evDir, "event-logs/split-1-5.evlog", 1, 5)
		if err != nil {
			t.Fatal(err)
		}
		ref610, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: makeTestEventLogRows(6, 10)}, evDir, "event-logs/split-6-10.evlog", 6, 10)
		if err != nil {
			t.Fatal(err)
		}
		wideIdx, err := BuildEventLogIndexSegmentFromEventLogSegments(evDir, []SegmentRef{ref15, ref610}, EventLogIndexSegmentPath(1, 10))
		if err != nil {
			t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
		}
		if err := PublishManifest(evDir, NewManifest(0, 0, []SegmentRef{ref15, ref610, wideIdx})); err != nil {
			t.Fatal(err)
		}
		evOld, err := LoadProductionManifest(evDir)
		if err != nil {
			t.Fatal(err)
		}
		evRunner := &Runner{cfg: Config{Dir: evDir}}
		narrowMainOnly, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: makeTestEventLogRows(1, 5)}, evDir, "event-logs/replace-main-1-5.evlog", 1, 5)
		if err != nil {
			t.Fatal(err)
		}
		// Verify structural coverage guard alone WOULD allow narrowMainOnly (it covers ref15 and does not overlap wideIdx's Kind):
		if err := validateEventLogCoveragePreserved(evOld, []SegmentRef{narrowMainOnly}); err != nil {
			t.Fatalf("expected structural coverage guard alone to pass main-only [1,5] replacement, got: %v", err)
		}
		// Yet integrateWithRetiredMetadataSweepValidated with validateEventLogRewriteTarget MUST reject because wideIdx [1,10] crosses [1,5]!
		if _, _, err := evRunner.integrateWithRetiredMetadataSweepValidated(ctx, NewAggregator(evDir), 0, 0, []SegmentRef{narrowMainOnly}, evOld, func(current *Manifest) error {
			return validateEventLogRewriteTarget(current, 1, 5)
		}); err == nil {
			t.Fatal("expected validated cold-builder sweep callback to reject [1,5] replacement crossing active SegmentEventLogIndex [1,10]")
		}
	})
}

func TestStorage11_Round3_RemoveUnreferencedRoutingAndNonStagedDurability(t *testing.T) {
	ctx := context.Background()

	t.Run("removeUnreferencedBuiltRoutingFile_retains_post_rename_active_and_corrupt_manifest", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x66)
		histRefs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		if err := PublishManifest(dir, NewManifest(1, 1, histRefs)); err != nil {
			t.Fatal(err)
		}
		preBuild, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}

		storRef, ok, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, preBuild, 1, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 1, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !ok {
			t.Fatalf("buildStorageHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}
		// Simulate post-rename syncDir failure: Integrate returns error, YET storRef is
		// ALREADY active inside the renamed on-disk manifest.json!
		errSync := errors.New("injected syncDir failure after rename")
		if _, err := NewAggregator(dir).integrateWithSync(1, 1, []SegmentRef{storRef}, func(string) error { return errSync }); !errors.Is(err, errSync) {
			t.Fatalf("expected injected syncDir error, got: %v", err)
		}
		// Caller passes PRE-BUILD manifest into removeUnreferencedBuiltRoutingFile:
		// must reload live manifest under manifestPublicationMu and RETAIN storRef!
		removeUnreferencedBuiltRoutingFile(dir, preBuild, storRef)
		if _, statErr := os.Stat(filepath.Join(dir, storRef.Path)); statErr != nil {
			t.Fatalf("removeUnreferencedBuiltRoutingFile deleted active post-rename routing file: %v", statErr)
		}

		// Corrupt manifest.json: must fail closed and RETAIN unreferenced candidate.
		orphanRef := storRef
		orphanRef.Path = "history/corrupt-manifest-keep.route"
		if err := os.WriteFile(filepath.Join(dir, orphanRef.Path), []byte("routing-bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ManifestFile), []byte("{corrupt-json"), 0o600); err != nil {
			t.Fatal(err)
		}
		loadedManifestCache.clear()
		removeUnreferencedBuiltRoutingFile(dir, preBuild, orphanRef)
		if _, statErr := os.Stat(filepath.Join(dir, orphanRef.Path)); statErr != nil {
			t.Fatalf("removeUnreferencedBuiltRoutingFile deleted file despite unreadable manifest: %v", statErr)
		}

		// Restore valid manifest WITH storRef, publish a signed catalog retaining storRef,
		// then revert live manifest to preBuild (so storRef is referenced ONLY by the
		// published snapshot catalog): removeUnreferencedBuiltRoutingFile MUST retain storRef!
		catChain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x11}).Hex(), ForkConfigHash: checksumBytes([]byte("cat-chain"))}
		withStor := cloneManifest(preBuild)
		withStor.Generation = preBuild.Generation + 10
		withStor.Chain = &catChain
		withStor.Segments = append(append([]SegmentRef(nil), preBuild.Segments...), storRef)
		if err := PublishManifest(dir, withStor); err != nil {
			t.Fatal(err)
		}
		_, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
		}
		reverted := cloneManifest(preBuild)
		reverted.Generation = withStor.Generation + 1
		if err := PublishManifest(dir, reverted); err != nil {
			t.Fatal(err)
		}
		removeUnreferencedBuiltRoutingFile(dir, preBuild, storRef)
		if _, statErr := os.Stat(filepath.Join(dir, storRef.Path)); statErr != nil {
			t.Fatalf("removeUnreferencedBuiltRoutingFile deleted file still pinned by published snapshot catalog: %v", statErr)
		}

		// Genuinely unreferenced routing file with an ACTUAL cached FD in ImmutableReadCache:
		// removeUnreferencedBuiltRoutingFile MUST evict the cached descriptor AND remove the file!
		dirEvict := t.TempDir()
		histRefs2 := writeStorageRoutingTestSegment(t, dirEvict, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		if err := PublishManifest(dirEvict, NewManifest(1, 1, histRefs2)); err != nil {
			t.Fatal(err)
		}
		base2, err := LoadProductionManifest(dirEvict)
		if err != nil {
			t.Fatal(err)
		}
		unpubStorRef, ok, err := buildStorageHistoryRoutingWithPolicy(ctx, dirEvict, base2, 1, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 1, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !ok {
			t.Fatalf("buildStorageHistoryRoutingWithPolicy(dirEvict): ok=%v err=%v", ok, err)
		}
		cache := newImmutableReadCache(dirEvict, DefaultImmutableReadCacheConfig())
		defer cache.Close()
		cachedStor, err := cache.acquireStorageRouting(ctx, dirEvict, unpubStorRef)
		if err != nil {
			t.Fatalf("acquireStorageRouting: %v", err)
		}
		_ = cachedStor.Close()
		if st := cache.Stats(); st.StorageOpenFDs != 1 {
			t.Fatalf("expected 1 cached storage routing FD before cleanup, got %+v", st)
		}
		removeUnreferencedBuiltRoutingFile(dirEvict, base2, unpubStorRef)
		if st := cache.Stats(); st.StorageOpenFDs != 0 {
			t.Fatalf("removeUnreferencedBuiltRoutingFile failed to evict cached routing FD: %+v", st)
		}
		if _, statErr := os.Stat(filepath.Join(dirEvict, unpubStorRef.Path)); !os.IsNotExist(statErr) {
			t.Fatalf("expected genuinely unreferenced routing file to be removed, statErr=%v", statErr)
		}
	})

	t.Run("non_staged_retired_prune_and_compaction_cleanup_require_durable_sync", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x67)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
		if err := PublishManifest(dir, NewManifest(1, 2, append(append([]SegmentRef(nil), refs1...), refs2...))); err != nil {
			t.Fatal(err)
		}
		// Compact with NO staging binding registered, injecting a post-rename syncDir failure.
		errSync := errors.New("injected non-staged dir sync failure")
		if _, err := compactHistoryDomainContextWithSync(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}, nil, func(string) error {
			return errSync
		}); !errors.Is(err, errSync) {
			t.Fatalf("expected non-staged compaction post-rename sync error, got: %v", err)
		}

		// Non-staged retired prune MUST fail closed on syncDir error and NOT unlink G's inputs!
		if _, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, func(string) error { return errSync }); !errors.Is(err, errSync) {
			t.Fatalf("expected non-staged retired prune to fail closed on dir sync error, got: %v", err)
		}
		for _, ref := range refs1 {
			if _, statErr := os.Stat(filepath.Join(dir, ref.Path)); statErr != nil {
				t.Fatalf("non-staged retired prune unlinked %q before dir sync succeeded: %v", ref.Path, statErr)
			}
		}

		// History and event-log compaction cleanup helpers must also fail closed on syncDir error.
		var hist1 SegmentRef
		for _, r := range refs1 {
			if r.Kind == SegmentHistory {
				hist1 = r
			}
		}
		if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{{history: hist1}}, nil, func(string) error { return errSync }); !errors.Is(err, errSync) {
			t.Fatalf("expected deleteObsoleteHistoryCompactionFilesWithSync to fail on dir sync error, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, hist1.Path)); statErr != nil {
			t.Fatalf("history compaction cleanup unlinked %q before dir sync succeeded: %v", hist1.Path, statErr)
		}
		evRef := buildTestEventLogV5SegmentWithData(t, dir, "event-logs/sync-gate-test.evlog", 1, 8)
		if _, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{evRef}, nil, nil, func(string) error { return errSync }); !errors.Is(err, errSync) {
			t.Fatalf("expected deleteObsoleteEventLogCompactionFilesWithSync to fail on dir sync error, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, evRef.Path)); statErr != nil {
			t.Fatalf("event-log compaction cleanup unlinked %q before dir sync succeeded: %v", evRef.Path, statErr)
		}

		// Once dir sync succeeds, non-staged retired prune confirms durability and deletes retired inputs.
		pruned, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, syncSnapshotDir)
		if err != nil {
			t.Fatalf("non-staged retired prune with real syncSnapshotDir: %v", err)
		}
		if pruned.FilesDeleted == 0 {
			t.Fatalf("expected retired files to be pruned after durable sync, got: %+v", pruned)
		}
	})
}

// Round-4 re-review regression tests (P1-1, P1-2, P1-3, P2-2, P3).

type anchorCallbackEventLogReader struct {
	eventLogRowsReader
	anchorCalls  atomic.Int32
	onSecondCall func()
}

func (r *anchorCallbackEventLogReader) EventLogSourceBlockHash(fromBlock, toBlock uint64) (common.Hash, bool, error) {
	if r.anchorCalls.Add(1) == 2 && r.onSecondCall != nil {
		r.onSecondCall()
	}
	var h common.Hash
	binary.BigEndian.PutUint64(h[24:], toBlock)
	return h, true, nil
}

func TestStorage11_12_Round4_PendingOutputsProtectedFromPruneAndPeerCancel(t *testing.T) {
	ctx := context.Background()

	t.Run("non_manager_v2_rebuild_vs_retired_prune_verified_by_VerifyLoadedManifestFiles", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeTestEventLogRows(1, 4)

		// 1) Publish V2 [1,4] at content-addressed path P.
		v2Init, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&anchorCallbackEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: rows}},
			1, 4, EventLogBuildOptions{Version: EventLogSegmentVersion},
		)
		if err != nil {
			t.Fatalf("initial V2 build: %v", err)
		}
		origV2Path := eventLogRefs(v2Init.Manifest)[0].Path

		// 2) Rewrite [1,4] into V4, retiring P (no published catalog).
		if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&anchorCallbackEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: rows}},
			1, 4, EventLogBuildOptions{Version: EventLogSegmentV4Version},
		); err != nil {
			t.Fatalf("rewrite to V4: %v", err)
		}

		// 3-6) Rebuild original V2 contents via non-*Manager reader; pause on the 2nd
		// EventLogSourceBlockHash call (AFTER both V2 outputs are finalized on disk!)
		// and run PruneRetiredSegmentFiles(dir). Pending output pins MUST protect P
		// so publication succeeds and VerifyLoadedManifestFiles passes!
		var pruneRes *PruneRetiredSegmentFilesResult
		var pruneErr error
		rebuildReader := &anchorCallbackEventLogReader{
			eventLogRowsReader: eventLogRowsReader{rows: rows},
			onSecondCall: func() {
				pruneRes, pruneErr = PruneRetiredSegmentFiles(dir)
			},
		}
		rebuilt, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			rebuildReader, 1, 4, EventLogBuildOptions{Version: EventLogSegmentVersion},
		)
		if err != nil {
			t.Fatalf("rebuild V2 during concurrent retired prune: %v", err)
		}
		if pruneErr != nil {
			t.Fatalf("PruneRetiredSegmentFiles during rebuild: %v", pruneErr)
		}
		if pruneRes == nil || !pruneRes.DeferredForReaders {
			t.Fatalf("expected retired prune to defer/skip pending path %q, got %+v", origV2Path, pruneRes)
		}
		if gotPath := eventLogRefs(rebuilt.Manifest)[0].Path; gotPath != origV2Path {
			t.Fatalf("rebuilt V2 path = %q, want deterministic %q", gotPath, origV2Path)
		}
		if _, err := VerifyLoadedManifestFiles(dir, rebuilt.Manifest, VerifyManifestOptions{Context: ctx}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles failed after concurrent retired prune: %v", err)
		}

		// Also verify fail-closed physical existence check rejects publishing a missing file.
		missingRef := eventLogRefs(rebuilt.Manifest)[0]
		missingRef.Path = "log/definitely-missing-file.evlog"
		if _, err := NewAggregator(dir).integrateWithPhysicalCheck(0, 0, []SegmentRef{missingRef}); err == nil {
			t.Fatal("expected integrateWithPhysicalCheck to fail closed on missing physical file")
		}
	})

	t.Run("concurrent_routing_builders_cancelled_peer_retains_surviving_peer_output", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x68)
		histRefs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		if err := PublishManifest(dir, NewManifest(1, 1, histRefs)); err != nil {
			t.Fatal(err)
		}
		preBuild, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}

		// Two peer routing builders concurrently build the identical deterministic routing path P.
		ctxA, releaseA := withPendingOutputScope(ctx, dir)
		defer releaseA()
		ctxB, releaseB := withPendingOutputScope(ctx, dir)
		defer releaseB()

		refA, okA, err := buildStorageHistoryRoutingWithPolicy(ctxA, dir, preBuild, 1, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 1, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !okA {
			t.Fatalf("peer A build: ok=%v err=%v", okA, err)
		}
		refB, okB, err := buildStorageHistoryRoutingWithPolicy(ctxB, dir, preBuild, 1, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 1, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !okB {
			t.Fatalf("peer B build: ok=%v err=%v", okB, err)
		}
		if refA.Path != refB.Path {
			t.Fatalf("expected deterministic identical routing path: A=%q B=%q", refA.Path, refB.Path)
		}

		// Peer A is cancelled: releases ONLY its own pending pin, then runs cleanup.
		// Because Peer B still holds a pending pin on P, cleanup MUST retain P!
		releaseA()
		removeUnreferencedBuiltRoutingFile(dir, preBuild, refA)
		if _, statErr := os.Stat(filepath.Join(dir, refB.Path)); statErr != nil {
			t.Fatalf("cancelled peer A deleted surviving peer B's pending routing file: %v", statErr)
		}

		// Peer B publishes cleanly and passes VerifyLoadedManifestFiles!
		published, err := NewAggregator(dir).integrateWithPhysicalCheck(preBuild.VisibleTxStart, preBuild.VisibleTxEnd, []SegmentRef{refB})
		releaseB()
		if err != nil {
			t.Fatalf("peer B integrateWithPhysicalCheck: %v", err)
		}
		if _, err := VerifyLoadedManifestFiles(dir, published, VerifyManifestOptions{Context: ctx}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles failed after peer A cancel + peer B publish: %v", err)
		}
	})
}

func TestStorage11_12_Round4_InnerHistoryBuilderFailureRetainsActiveAndPublished(t *testing.T) {
	ctx := context.Background()

	t.Run("duplicate_stream_build_failure_after_segment_finalize_retains_active_segment", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x69)
		change := storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1")
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		if err := rawdb.WriteStateTxRange(db, 1, common.Hash{1}, 1, 1); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChange(db, change); err != nil {
			t.Fatal(err)
		}

		cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		if !ok {
			t.Fatal("missing state-domain-change domain cfg")
		}
		refTemplate := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        1,
			ToTxNum:          1,
			AggregationSteps: 1,
			Path:             stateDomainChangeHistorySegmentPath(1, 1),
		}
		// Initial clean build to establish activeSegPath in manifest.
		probeRes, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContext(ctx, db, dir, refTemplate, cfg, etl.Options{}, nil)
		if err != nil {
			t.Fatalf("initial history build: %v", err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, probeRes.refs)); err != nil {
			t.Fatal(err)
		}
		var activeSegPath string
		for _, r := range probeRes.refs {
			if r.Kind == SegmentHistory {
				activeSegPath = r.Path
			}
		}

		// Re-run streaming builder on identical data, deterministically cancelling
		// IMMEDIATELY after segmentTmp.FinalizeContext has renamed over activeSegPath
		// and before companion finalization completes.
		var hookCalled atomic.Bool
		var hookedPath string
		prevHook := testAfterHistorySegmentFinalizeHook
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			hookCalled.Store(true)
			hookedPath = historyRef.Path
			return context.Canceled
		}
		defer func() { testAfterHistorySegmentFinalizeHook = prevHook }()

		_, buildErr := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContext(ctx, db, dir, refTemplate, cfg, etl.Options{}, nil)
		if !errors.Is(buildErr, context.Canceled) {
			t.Fatalf("expected deterministic post-rename context.Canceled, got: %v", buildErr)
		}
		if !hookCalled.Load() || hookedPath != activeSegPath {
			t.Fatalf("expected post-rename hook on active path %q, got called=%v path=%q", activeSegPath, hookCalled.Load(), hookedPath)
		}
		if _, statErr := os.Stat(filepath.Join(dir, activeSegPath)); statErr != nil {
			t.Fatalf("failed duplicate build deleted active segment %q: %v", activeSegPath, statErr)
		}
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyLoadedManifestFiles(dir, m, VerifyManifestOptions{Context: ctx}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles failed after duplicate build failure: %v", err)
		}
	})

	t.Run("duplicate_compaction_failure_retains_published_generation_file", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x6a)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
		catChain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x12}).Hex(), ForkConfigHash: checksumBytes([]byte("comp-chain"))}
		origManifest := NewManifestForChain(1, 2, append(append([]SegmentRef(nil), refs1...), refs2...), catChain)
		if err := PublishManifest(dir, origManifest); err != nil {
			t.Fatal(err)
		}
		// Compact [1,2] and pin that generation in a signed snapshot catalog.
		res, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2})
		if err != nil || !res.Merged {
			t.Fatalf("initial compaction: merged=%v err=%v", res.Merged, err)
		}
		_, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
		}
		var mergedSeg SegmentRef
		for _, r := range res.Segments {
			if r.Kind == SegmentHistory {
				mergedSeg = r
			}
		}
		// Restore manifest back to [1,1]+[2,2] so mergedSeg is referenced ONLY by the
		// published snapshot catalog (not by live manifest.Segments or selection inputs).
		restored := cloneManifest(origManifest)
		restored.Generation = 10
		if err := PublishManifest(dir, restored); err != nil {
			t.Fatal(err)
		}

		// Deterministically cancel immediately AFTER mergedSeg has been finalized
		// and before companion finalization completes, proving inner failure defer
		// retains the published-generation segment.
		cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		cands := historyCompactionCandidates(restored, cfg)
		sel, ok := selectHistoryCompactionCandidatesRunAtLeast(cands, 2, 2)
		if !ok {
			t.Fatal("failed to select compaction candidates")
		}
		var hookCalled atomic.Bool
		var hookedPath string
		prevHook := testAfterHistorySegmentFinalizeHook
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			hookCalled.Store(true)
			hookedPath = historyRef.Path
			return context.Canceled
		}
		defer func() { testAfterHistorySegmentFinalizeHook = prevHook }()

		if _, compErr := compactStateDomainChangeBinaryHistoryRunContext(ctx, dir, cfg, sel); !errors.Is(compErr, context.Canceled) {
			t.Fatalf("expected deterministic post-rename context.Canceled, got: %v", compErr)
		}
		if !hookCalled.Load() || hookedPath != mergedSeg.Path {
			t.Fatalf("expected post-rename hook on published path %q, got called=%v path=%q", mergedSeg.Path, hookCalled.Load(), hookedPath)
		}
		if _, statErr := os.Stat(filepath.Join(dir, mergedSeg.Path)); statErr != nil {
			t.Fatalf("failed duplicate compaction deleted published-generation segment %q: %v", mergedSeg.Path, statErr)
		}
	})
}

func TestStorage11_12_Round4_RetiredPruneSingleSnapshotAndABAProtection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0x6b)
	refsP := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
	refsQ := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))

	// Manifest B: Q is active, P is retired.
	mB := NewManifest(2, 2, refsQ)
	mB.Generation = 2
	mB.Retired = append([]SegmentRef(nil), refsP...)
	if err := PublishManifest(dir, mB); err != nil {
		t.Fatal(err)
	}

	// Manifest A: P is active again (simulating complete-manifest restoration during verifyActive).
	mA := NewManifest(1, 2, append(append([]SegmentRef(nil), refsP...), refsQ...))
	mA.Generation = 1
	mA.Retired = append([]SegmentRef(nil), refsP...)

	// (a) Mid-prune manifest transition B -> A during verifyActive MUST defer and retain P!
	pruneRes, err := PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, func(ctx context.Context, d string, m *Manifest) error {
		return PublishManifest(d, mA)
	})
	if err != nil {
		t.Fatalf("PruneRetiredSegmentFilesContextWithVerifier(B->A): %v", err)
	}
	if !pruneRes.DeferredForReaders || pruneRes.FilesDeleted != 0 {
		t.Fatalf("expected deferral on B->A manifest change, got %+v", pruneRes)
	}
	for _, ref := range refsP {
		if _, statErr := os.Stat(filepath.Join(dir, ref.Path)); statErr != nil {
			t.Fatalf("active segment %q deleted during B->A transition: %v", ref.Path, statErr)
		}
	}

	// (b) Even when P appears in BOTH Segments and Retired of live manifest A,
	// liveActive explicitly excludes P and preserves every file on disk.
	pruneResA, err := PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, func(context.Context, string, *Manifest) error { return nil })
	if err != nil {
		t.Fatalf("PruneRetiredSegmentFilesContextWithVerifier(A): %v", err)
	}
	if pruneResA.FilesDeleted != 0 || pruneResA.FilesSkippedActive < len(refsP) {
		t.Fatalf("expected active-and-retired P to be skipped, got %+v", pruneResA)
	}
	for _, ref := range refsP {
		if _, statErr := os.Stat(filepath.Join(dir, ref.Path)); statErr != nil {
			t.Fatalf("active segment %q deleted: %v", ref.Path, statErr)
		}
	}
}

func TestStorage11_Round4_StagingVerifierReentryVerifyTailPanicAndPageCache(t *testing.T) {
	ctx := context.Background()

	t.Run("staging_verifyActive_reentering_publication_read_does_not_deadlock", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x6c)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
		m := NewManifest(2, 2, refs2)
		m.Retired = append([]SegmentRef(nil), refs1...)
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		root := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		identity := rawdb.HistoryStagingIdentity{Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{2}, TargetID: [32]byte{3}}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(abs)) })
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}

		var verifierCalled atomic.Bool
		done := make(chan error, 1)
		go func() {
			_, err := PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, func(vctx context.Context, d string, _ *Manifest) error {
				verifierCalled.Store(true)
				rel, err := AcquireHistoryStagingPublicationRead(vctx, d)
				if err != nil {
					return err
				}
				rel()
				return nil
			})
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("staging verifier re-entry failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("PruneRetiredSegmentFilesContextWithVerifier deadlocked when verifyActive called AcquireHistoryStagingPublicationRead")
		}
		if !verifierCalled.Load() {
			t.Fatal("verifyActive callback did not execute during staging retired prune")
		}

		// Verify AcquireHistoryStagingQuarantineRetirement releases its publication
		// read admission if verifyTail panics, so a subsequent acquireWrite succeeds immediately!
		const wantPanic = "verifyTail-panic-test"
		var gotPanic any
		func() {
			defer func() { gotPanic = recover() }()
			_, _ = AcquireHistoryStagingQuarantineRetirement(ctx, dir, func(context.Context, *Manifest) error {
				panic(wantPanic)
			})
		}()
		if gotPanic != wantPanic {
			t.Fatalf("got panic %v, want %q", gotPanic, wantPanic)
		}
		binding, present := historyStagingRetentionFor(dir)
		if !present {
			t.Fatal("missing staging binding")
		}
		writeCtx, cancelWrite := context.WithTimeout(ctx, 2*time.Second)
		defer cancelWrite()
		relWrite, err := binding.publication.acquireWrite(writeCtx)
		if err != nil {
			t.Fatalf("publication write blocked after verifyTail panic (leaked read admission): %v", err)
		}
		relWrite()
	})

	t.Run("routing_page_cache_evicted_on_EvictPath_and_not_repopulated_after_retire_or_close", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x6d)
		acctChange := &rawdb.StateDomainChange{
			BlockNum: 1, BlockHash: common.Hash{1}, TxNum: 1, Seq: 0,
			FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, PrevExists: true, Prev: []byte("acct-1"),
		}
		storChange := storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "slot-1")
		storChange.Seq = 1
		histRefs := writeStorageRoutingTestSegment(t, dir, 1, 1, acctChange, storChange)
		if err := PublishManifest(dir, NewManifest(1, 1, histRefs)); err != nil {
			t.Fatal(err)
		}
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		acctRef, ok, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 1, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, defaultAccountRoutingShardPolicy(), true)
		if err != nil || !ok {
			t.Fatalf("buildAccountHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}
		storRef, ok, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 1, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 1, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !ok {
			t.Fatalf("buildStorageHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}

		cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer cache.Close()

		acctLookup, err := cache.acquireAccountRouting(ctx, dir, acctRef)
		if err != nil {
			t.Fatal(err)
		}
		defer acctLookup.Close()
		storLookup, err := cache.acquireStorageRouting(ctx, dir, storRef)
		if err != nil {
			t.Fatal(err)
		}
		defer storLookup.Close()

		// Warm page caches via lookups (account routing uses 21-byte domain+owner key).
		acctKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
		if _, _, _, err := acctLookup.lookup(ctx, acctKey); err != nil {
			t.Fatalf("acct lookup: %v", err)
		}
		storKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, storageRoutingTestSlot(1))
		if _, _, _, err := storLookup.lookup(ctx, storageHistoryRoutingKeyHash(storKey)); err != nil {
			t.Fatalf("stor lookup: %v", err)
		}
		cache.accPageMu.Lock()
		accPagesBefore := len(cache.accDirPages.items) + len(cache.accLeafPages.items)
		cache.accPageMu.Unlock()
		cache.storPageMu.Lock()
		storPagesBefore := len(cache.storDirPages.items) + len(cache.storLeafPages.items)
		cache.storPageMu.Unlock()
		if accPagesBefore == 0 || storPagesBefore == 0 {
			t.Fatalf("expected warmed routing pages: acc=%d stor=%d", accPagesBefore, storPagesBefore)
		}

		// EvictPath must clear matching page-cache entries immediately.
		cache.EvictPath(acctRef.Path)
		cache.EvictPath(storRef.Path)
		cache.accPageMu.Lock()
		accPagesAfterEvict := len(cache.accDirPages.items) + len(cache.accLeafPages.items)
		cache.accPageMu.Unlock()
		cache.storPageMu.Lock()
		storPagesAfterEvict := len(cache.storDirPages.items) + len(cache.storLeafPages.items)
		cache.storPageMu.Unlock()
		if accPagesAfterEvict != 0 || storPagesAfterEvict != 0 {
			t.Fatalf("EvictPath left stale routing pages: acc=%d stor=%d", accPagesAfterEvict, storPagesAfterEvict)
		}

		// Outstanding borrowed (now-retired) readers performing another lookup MUST NOT repopulate page caches!
		if _, _, _, err := acctLookup.lookup(ctx, acctKey); err != nil {
			t.Fatalf("retired acct lookup: %v", err)
		}
		if _, _, _, err := storLookup.lookup(ctx, storageHistoryRoutingKeyHash(storKey)); err != nil {
			t.Fatalf("retired stor lookup: %v", err)
		}
		cache.accPageMu.Lock()
		accPagesAfterRetiredRead := len(cache.accDirPages.items) + len(cache.accLeafPages.items)
		cache.accPageMu.Unlock()
		cache.storPageMu.Lock()
		storPagesAfterRetiredRead := len(cache.storDirPages.items) + len(cache.storLeafPages.items)
		cache.storPageMu.Unlock()
		if accPagesAfterRetiredRead != 0 || storPagesAfterRetiredRead != 0 {
			t.Fatalf("retired borrowed reader repopulated routing page cache: acc=%d stor=%d", accPagesAfterRetiredRead, storPagesAfterRetiredRead)
		}

		// Same guarantee after cache.Close() with an active borrowed reader.
		cache2 := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		borrowed2, err := cache2.acquireStorageRouting(ctx, dir, storRef)
		if err != nil {
			t.Fatal(err)
		}
		defer borrowed2.Close()
		if err := cache2.Close(); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := borrowed2.lookup(ctx, storageHistoryRoutingKeyHash(storKey)); err != nil {
			t.Fatalf("post-close borrowed lookup: %v", err)
		}
		cache2.storPageMu.Lock()
		postClosePages := len(cache2.storDirPages.items) + len(cache2.storLeafPages.items)
		cache2.storPageMu.Unlock()
		if postClosePages != 0 {
			t.Fatalf("borrowed reader repopulated closed cache's page cache: %d entries", postClosePages)
		}
	})
}

// --- Round-6 Regression & Concurrency Hardening Tests ---

type panickingAggregatorDB struct {
	base       AggregatorDB
	panicValue string
}

func (p panickingAggregatorDB) Has(key []byte) (bool, error) { return p.base.Has(key) }
func (p panickingAggregatorDB) Get(key []byte) ([]byte, error) {
	return p.base.Get(key)
}
func (p panickingAggregatorDB) NewIterator(prefix, start []byte) ethdb.Iterator {
	panic(p.panicValue)
}

func assertPendingOutputsEmptyForDir(t *testing.T, dir string) {
	t.Helper()
	norm := normalizeImmutableReadCacheDir(dir)
	pendingSnapshotOutputs.mu.Lock()
	active := pendingSnapshotOutputs.activeBuild[norm]
	pinned := len(pendingSnapshotOutputs.byDir[norm])
	deleting := len(pendingSnapshotOutputs.deleting[norm])
	pendingSnapshotOutputs.mu.Unlock()
	if active != 0 || pinned != 0 || deleting != 0 {
		t.Fatalf("pendingSnapshotOutputs leaked for %q: activeBuild=%d pinned=%d deleting=%d", norm, active, pinned, deleting)
	}
}

func TestStorage11_12_Round6_PendingOutputAndPublicationSafety(t *testing.T) {
	ctx := context.Background()

	// Codex #1 (P2-1): Reverse registration vs unlink race + concurrent Pin/Release stress.
	t.Run("reverse_delete_vs_pin_waits_for_unlink_and_pin_release_race_free", func(t *testing.T) {
		dir := t.TempDir()
		relPath := "history/reverse-race-test.route"

		endDelete, ok := beginPendingOutputDelete(dir, relPath)
		if !ok {
			t.Fatal("beginPendingOutputDelete unexpectedly denied on idle dir")
		}

		// Peer Pin(relPath) and beginPendingSnapshotBuild(dir) MUST wait until
		// endDelete completes so no peer can rename before a stale unlink runs.
		scope := newPendingOutputScope(dir)
		defer scope.Release()
		pinDone := make(chan struct{})
		go func() {
			scope.Pin(relPath)
			close(pinDone)
		}()
		buildDone := make(chan func(), 1)
		go func() {
			buildDone <- beginPendingSnapshotBuild(dir)
		}()

		select {
		case <-pinDone:
			t.Fatal("Pin succeeded while beginPendingOutputDelete was still active")
		case endBuild := <-buildDone:
			endBuild()
			t.Fatal("beginPendingSnapshotBuild succeeded while beginPendingOutputDelete was still active")
		case <-time.After(40 * time.Millisecond):
		}

		// Releasing the delete reservation must unblock both waiters immediately.
		endDelete()

		select {
		case <-pinDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Pin did not unblock after endDelete")
		}
		var endBuild func()
		select {
		case endBuild = <-buildDone:
		case <-time.After(2 * time.Second):
			t.Fatal("beginPendingSnapshotBuild did not unblock after endDelete")
		}
		// While pinned / building, another beginPendingOutputDelete must be denied.
		if _, allowed := beginPendingOutputDelete(dir, relPath); allowed {
			t.Fatal("beginPendingOutputDelete allowed while path pinned and build active")
		}
		endBuild()
		scope.Release()
		assertPendingOutputsEmptyForDir(t, dir)

		// Concurrent Pin + Release + beginPendingOutputDelete race stress.
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				p := fmt.Sprintf("history/stress-%d.route", id%3)
				for iter := 0; iter < 100; iter++ {
					s := newPendingOutputScope(dir)
					var inner sync.WaitGroup
					inner.Add(2)
					go func() {
						defer inner.Done()
						s.Pin(p)
					}()
					go func() {
						defer inner.Done()
						s.Release()
					}()
					inner.Wait()
					s.Release()
					if fin, ok := beginPendingOutputDelete(dir, p); ok {
						fin()
					}
				}
			}(i)
		}
		wg.Wait()
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// Codex #2 (P2-3): Recovered panic during active-build acquisition leaves registries empty.
	t.Run("recovered_builder_panics_never_leak_pending_registries", func(t *testing.T) {
		dir := t.TempDir()
		baseDB := rawdb.NewMemoryDatabase()
		defer baseDB.Close()
		panicDB := panickingAggregatorDB{base: baseDB, panicValue: "injected-builder-panic"}

		mustPanic := func(name string, fn func()) {
			t.Helper()
			var recovered any
			func() {
				defer func() { recovered = recover() }()
				fn()
			}()
			if recovered != "injected-builder-panic" {
				t.Fatalf("%s: recovered=%v, want injected-builder-panic", name, recovered)
			}
			assertPendingOutputsEmptyForDir(t, dir)
		}

		agg := NewAggregator(dir)
		mustPanic("BuildDerivedIndexes(BalanceTraces)", func() {
			_, _ = agg.BuildDerivedIndexes(panicDB, 1, 2, AggregatorBuildDerivedOptions{BalanceTraces: true})
		})
		mustPanic("BuildDerivedIndexes(SectionBlooms)", func() {
			_, _ = agg.BuildDerivedIndexes(panicDB, 0, rawdb.SectionBloomBlockPerSection-1, AggregatorBuildDerivedOptions{SectionBlooms: true})
		})
		mustPanic("Build", func() {
			_, _ = agg.Build(panicDB, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 1})
		})
		mustPanic("BuildLatestContext", func() {
			_, _ = agg.BuildLatestContext(ctx, panicDB, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 1})
		})

		// Compactor fallback CompactHistory panic must also release activeBuild.
		owner := coldBuilderOwner(0x71)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
		if err := PublishManifest(dir, NewManifest(1, 2, append(append([]SegmentRef(nil), refs1...), refs2...))); err != nil {
			t.Fatal(err)
		}
		panicCfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		panicCfg.CompactHistoryContext = nil
		panicCfg.CompactHistory = func(string, DomainCfg, historyCompactionSelection) ([]SegmentRef, error) {
			panic("injected-builder-panic")
		}
		mustPanic("compactHistoryDomainContextWithSync(CompactHistory)", func() {
			_, _ = compactHistoryDomainContextWithSync(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}, &panicCfg, syncSnapshotDir)
		})
		// Ensure retired prune is NOT permanently deferred after the recovered panics.
		if _, err := PruneRetiredSegmentFiles(dir); err != nil {
			t.Fatalf("PruneRetiredSegmentFiles after recovered panics: %v", err)
		}
	})

	// Codex #3 (P1-1): Narrower stale history compaction [1,2] rejected after wider [1,4] published.
	t.Run("stale_narrower_history_compaction_rejected_after_wider_replacement", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x72)
		var allLeafRefs []SegmentRef
		for tx := uint64(1); tx <= 4; tx++ {
			leaf := writeStorageRoutingTestSegment(t, dir, tx, tx, storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), fmt.Sprintf("v%d", tx)))
			allLeafRefs = append(allLeafRefs, leaf...)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x33}).Hex(), ForkConfigHash: checksumBytes([]byte("p1-1-chain"))}
		if err := PublishManifest(dir, NewManifestForChain(1, 4, allLeafRefs, chain)); err != nil {
			t.Fatal(err)
		}

		// Pre-select wider [1,4] candidates from the initial manifest.
		initManifest, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		widerCands := historyCompactionCandidates(initManifest, cfg)
		widerSel, ok := selectHistoryCompactionCandidatesRunAtLeast(widerCands, 4, 4)
		if !ok {
			t.Fatal("failed to select [1,4] compaction candidates")
		}

		// Pause Compactor A ([1,2]) immediately after finalizing its [1,2] segment,
		// publish the wider [1,4] replacement (simulating a concurrent publisher/tool
		// replacing [1..4] with [1,4]), then allow A to resume and try to integrate.
		var widerPublished atomic.Bool
		var widerErr error
		prevHook := testAfterHistorySegmentFinalizeHook
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			if historyRef.FromTxNum == 1 && historyRef.ToTxNum == 2 && widerPublished.CompareAndSwap(false, true) {
				widerRefs, err := compactStateDomainChangeBinaryHistoryRunContext(ctx, dir, cfg, widerSel)
				if err != nil {
					widerErr = err
					return nil
				}
				_, widerErr = NewAggregator(dir).integrateWithPhysicalCheck(1, 4, widerRefs)
			}
			return nil
		}
		defer func() { testAfterHistorySegmentFinalizeHook = prevHook }()

		narrowRes, narrowErr := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2})
		if !widerPublished.Load() || widerErr != nil {
			t.Fatalf("wider compaction B [1,4] failed: published=%v err=%v", widerPublished.Load(), widerErr)
		}
		if narrowErr == nil {
			t.Fatalf("expected stale narrower compaction A [1,2] to fail closed after [1,4] published, got merged=%+v", narrowRes)
		}

		live, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if live.VisibleTxStart != 1 || live.VisibleTxEnd != 4 {
			t.Fatalf("unexpected visible tx range [%d,%d], want [1,4]", live.VisibleTxStart, live.VisibleTxEnd)
		}
		var activeHistory []SegmentRef
		for _, ref := range live.Segments {
			if ref.Kind == SegmentHistory && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
				activeHistory = append(activeHistory, ref)
			}
		}
		if len(activeHistory) != 1 || activeHistory[0].FromTxNum != 1 || activeHistory[0].ToTxNum != 4 {
			t.Fatalf("wider [1,4] history coverage corrupted: active=%+v", activeHistory)
		}
		if _, err := VerifyLoadedManifestFiles(dir, live, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles after rejected stale compaction: %v", err)
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// Codex #4 & Round-7 #7 (P1-2): Reader-built balance traces and section blooms survive
	// concurrent retired prune triggered POST-FINALIZATION and PRE-INTEGRATION (after endBuild()
	// has released directory-wide activeBuild, so ONLY per-path pending pins protect the files).
	t.Run("reader_built_balance_trace_and_section_bloom_protected_against_retired_prune", func(t *testing.T) {
		// (a) Balance traces from reader.
		btDir := t.TempDir()
		srcP := rawdb.NewMemoryChainDB()
		srcQ := rawdb.NewMemoryChainDB()
		owner := balanceTraceTestAddress(0x73)
		for _, blk := range []int64{10, 12} {
			traceP := balanceTraceTestBlockTrace(blk, blk*100)
			traceP.TransactionBalanceTrace = []*contractpb.TransactionBalanceTrace{{
				Operation: []*contractpb.TransactionBalanceTrace_Operation{{
					Address: owner.Bytes(),
					Amount:  blk,
				}},
			}}
			if err := rawdb.WriteBlockBalanceTrace(srcP, blk, traceP); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteAccountTrace(srcP, owner.Bytes(), blk, blk*100); err != nil {
				t.Fatal(err)
			}
			traceQ := balanceTraceTestBlockTrace(blk, blk*200+7)
			traceQ.TransactionBalanceTrace = []*contractpb.TransactionBalanceTrace{{
				Operation: []*contractpb.TransactionBalanceTrace_Operation{{
					Address: owner.Bytes(),
					Amount:  blk + 5,
				}},
			}}
			if err := rawdb.WriteBlockBalanceTrace(srcQ, blk, traceQ); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteAccountTrace(srcQ, owner.Bytes(), blk, blk*200+7); err != nil {
				t.Fatal(err)
			}
		}
		initialBT, err := NewAggregator(btDir).BuildBalanceTraces(srcP, 10, 12)
		if err != nil {
			t.Fatalf("initial BuildBalanceTraces: %v", err)
		}
		origBTPath := initialBT.Segments[0].Path
		// Replace [10,12] with same-range distinct Q so origBTPath moves into manifest.Retired
		// without displacing any wider range.
		if _, err := NewAggregator(btDir).BuildBalanceTraces(srcQ, 10, 12); err != nil {
			t.Fatalf("replacement BuildBalanceTraces: %v", err)
		}

		// Rebuild P [10,12] via BuildBalanceTracesFromReaderWithOptions and trigger
		// PruneRetiredSegmentFiles POST-FINALIZATION / POST-endBuild / PRE-INTEGRATION!
		btSourceDir := t.TempDir()
		if _, err := NewAggregator(btSourceDir).BuildBalanceTraces(srcP, 10, 12); err != nil {
			t.Fatalf("source BuildBalanceTraces: %v", err)
		}
		btMgr, err := OpenManager(btSourceDir)
		if err != nil {
			t.Fatalf("OpenManager(btSource): %v", err)
		}
		var btPruneRes *PruneRetiredSegmentFilesResult
		var btPruneErr error
		var btHookRan atomic.Bool
		prevSidecarHook := testBeforeReaderSidecarIntegrateHook
		testBeforeReaderSidecarIntegrateHook = func(d string, ref SegmentRef) {
			if d != btDir {
				return
			}
			btHookRan.Store(true)
			if hasPendingSnapshotBuild(d) {
				t.Errorf("expected activeBuild to be released before integration hook; per-path pin must protect %q", ref.Path)
			}
			if _, statErr := os.Stat(filepath.Join(d, ref.Path)); statErr != nil {
				t.Errorf("expected finalized file %q on disk before hook: %v", ref.Path, statErr)
			}
			btPruneRes, btPruneErr = PruneRetiredSegmentFiles(d)
		}
		rebuiltBT, err := NewAggregator(btDir).BuildBalanceTracesFromReaderWithOptions(btMgr, 10, 12, RestoreETLOptions{})
		testBeforeReaderSidecarIntegrateHook = prevSidecarHook
		if err != nil {
			t.Fatalf("BuildBalanceTracesFromReaderWithOptions during post-finalize retired prune: %v", err)
		}
		if !btHookRan.Load() || btPruneErr != nil {
			t.Fatalf("balance-trace post-finalize hook=%v pruneErr=%v", btHookRan.Load(), btPruneErr)
		}
		if btPruneRes == nil || !btPruneRes.DeferredForReaders || btPruneRes.FilesDeleted != 0 {
			t.Fatalf("expected balance-trace prune to defer on per-path pin, got %+v", btPruneRes)
		}
		if rebuiltBT.Segments[0].Path != origBTPath {
			t.Fatalf("expected deterministic balance-trace path %q, got %q", origBTPath, rebuiltBT.Segments[0].Path)
		}
		if _, err := VerifyLoadedManifestFiles(btDir, rebuiltBT.Manifest, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles(balance-trace): %v", err)
		}
		assertPendingOutputsEmptyForDir(t, btDir)

		// (b) Section blooms from reader (post-finalization, post-endBuild, pre-integration).
		sbDir := t.TempDir()
		sbSrcP := rawdb.NewMemoryChainDB()
		sbSrcQ := rawdb.NewMemoryChainDB()
		rowA := sectionBloomTestEncodedBit(t, 5)
		rowB := sectionBloomTestEncodedBit(t, 7)
		if err := rawdb.WriteSectionBloom(sbSrcP, 0, 11, rowA); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteSectionBloom(sbSrcQ, 0, 11, rowB); err != nil {
			t.Fatal(err)
		}
		sec1End := uint64(rawdb.SectionBloomBlockPerSection - 1)
		initialSB, err := NewAggregator(sbDir).BuildSectionBlooms(sbSrcP, 0, sec1End)
		if err != nil {
			t.Fatalf("initial BuildSectionBlooms: %v", err)
		}
		origSBPath := initialSB.Segments[0].Path
		if _, err := NewAggregator(sbDir).BuildSectionBlooms(sbSrcQ, 0, sec1End); err != nil {
			t.Fatalf("replacement BuildSectionBlooms: %v", err)
		}

		sbSourceDir := t.TempDir()
		if _, err := NewAggregator(sbSourceDir).BuildSectionBlooms(sbSrcP, 0, sec1End); err != nil {
			t.Fatalf("source BuildSectionBlooms: %v", err)
		}
		sbMgr, err := OpenManager(sbSourceDir)
		if err != nil {
			t.Fatalf("OpenManager(sbSource): %v", err)
		}
		var sbPruneRes *PruneRetiredSegmentFilesResult
		var sbPruneErr error
		var sbHookRan atomic.Bool
		testBeforeReaderSidecarIntegrateHook = func(d string, ref SegmentRef) {
			if d != sbDir {
				return
			}
			sbHookRan.Store(true)
			if hasPendingSnapshotBuild(d) {
				t.Errorf("expected activeBuild to be released before section-bloom integration hook")
			}
			if _, statErr := os.Stat(filepath.Join(d, ref.Path)); statErr != nil {
				t.Errorf("expected finalized section-bloom file %q on disk before hook: %v", ref.Path, statErr)
			}
			sbPruneRes, sbPruneErr = PruneRetiredSegmentFiles(d)
		}
		rebuiltSB, err := NewAggregator(sbDir).BuildSectionBloomsFromReaderWithOptions(sbMgr, 0, sec1End, RestoreETLOptions{})
		testBeforeReaderSidecarIntegrateHook = prevSidecarHook
		if err != nil {
			t.Fatalf("BuildSectionBloomsFromReaderWithOptions during post-finalize retired prune: %v", err)
		}
		if !sbHookRan.Load() || sbPruneErr != nil {
			t.Fatalf("section-bloom post-finalize hook=%v pruneErr=%v", sbHookRan.Load(), sbPruneErr)
		}
		if sbPruneRes == nil || !sbPruneRes.DeferredForReaders || sbPruneRes.FilesDeleted != 0 {
			t.Fatalf("expected section-bloom prune to defer on per-path pin, got %+v", sbPruneRes)
		}
		if rebuiltSB.Segments[0].Path != origSBPath {
			t.Fatalf("expected deterministic section-bloom path %q, got %q", origSBPath, rebuiltSB.Segments[0].Path)
		}
		if _, err := VerifyLoadedManifestFiles(sbDir, rebuiltSB.Manifest, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles(section-bloom): %v", err)
		}
		assertPendingOutputsEmptyForDir(t, sbDir)
	})

	// Codex #5 (P1-3): Duplicate balance-trace validation failure retains active deterministic file.
	t.Run("duplicate_balance_trace_validation_failure_retains_active_file", func(t *testing.T) {
		dir := t.TempDir()
		src := rawdb.NewMemoryChainDB()
		owner := balanceTraceTestAddress(0x74)
		if err := rawdb.WriteBlockBalanceTrace(src, 10, balanceTraceTestBlockTrace(10, 1000)); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteAccountTrace(src, owner.Bytes(), 10, 1000); err != nil {
			t.Fatal(err)
		}
		res, err := NewAggregator(dir).BuildBalanceTraces(src, 10, 10)
		if err != nil {
			t.Fatalf("initial BuildBalanceTraces: %v", err)
		}
		activePath := res.Segments[0].Path
		origBytes, err := os.ReadFile(filepath.Join(dir, activePath))
		if err != nil {
			t.Fatal(err)
		}

		// Inject a validation error on the duplicate rebuild and confirm the active
		// file at activePath is untouched and NOT deleted.
		injectedErr := errors.New("injected balance-trace transient validation error")
		prevValidate := balanceTracePreRenameValidate
		var validatedTmpPath string
		balanceTracePreRenameValidate = func(absPath string, ref SegmentRef) error {
			validatedTmpPath = absPath
			if ref.Path != activePath {
				return fmt.Errorf("unexpected ref path %q, want %q", ref.Path, activePath)
			}
			return injectedErr
		}
		defer func() { balanceTracePreRenameValidate = prevValidate }()

		if _, err := NewAggregator(dir).BuildBalanceTraces(src, 10, 10); !errors.Is(err, injectedErr) {
			t.Fatalf("expected injected validation error, got: %v", err)
		}
		if validatedTmpPath == "" || validatedTmpPath == filepath.Join(dir, activePath) {
			t.Fatalf("expected validation to run on private temp file before rename, got %q", validatedTmpPath)
		}
		if _, err := os.Stat(validatedTmpPath); !os.IsNotExist(err) {
			t.Fatalf("private temp file %q was not cleaned up after validation failure: %v", validatedTmpPath, err)
		}
		afterBytes, err := os.ReadFile(filepath.Join(dir, activePath))
		if err != nil {
			t.Fatalf("duplicate validation failure removed active balance trace %q: %v", activePath, err)
		}
		if !bytes.Equal(origBytes, afterBytes) {
			t.Fatal("active balance-trace bytes changed on failed duplicate rebuild")
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyManifestFiles after failed duplicate balance trace: %v", err)
		}
	})

	// Codex #6 (P2-2): Reference-container build and compaction cancellation cleanup retain active outputs.
	t.Run("reference_container_build_and_merge_cancellation_retains_active_outputs", func(t *testing.T) {
		// (a) Reference-container build.
		srcDB, _, closeDB := referenceBuildSource(t, "shared")
		defer closeDB()
		view, releaseView, err := rawdb.AcquireStateHistoryReadView(srcDB)
		if err != nil {
			t.Fatal(err)
		}
		defer releaseView()

		refDir := t.TempDir()
		relPath := stateDomainChangeHistorySegmentPath(1, 12)
		builtRefs, _, err := BuildStateHistoryReferenceTrioReadContext(ctx, view, refDir, 1, 12, 1, 4, relPath, etl.Options{}, 0)
		if err != nil {
			t.Fatalf("initial reference build: %v", err)
		}
		if err := PublishManifest(refDir, NewManifest(1, 12, builtRefs)); err != nil {
			t.Fatal(err)
		}
		activeRefSeg := referenceBuildHistoryRef(t, builtRefs).Path

		var buildHookCalled atomic.Bool
		var buildHookPath string
		prevHook := testAfterHistorySegmentFinalizeHook
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			buildHookCalled.Store(true)
			buildHookPath = historyRef.Path
			return context.Canceled
		}
		_, _, buildErr := BuildStateHistoryReferenceTrioReadContext(ctx, view, refDir, 1, 12, 1, 4, relPath, etl.Options{}, 0)
		testAfterHistorySegmentFinalizeHook = prevHook

		if !errors.Is(buildErr, context.Canceled) {
			t.Fatalf("expected reference build context.Canceled, got: %v", buildErr)
		}
		if !buildHookCalled.Load() || buildHookPath != activeRefSeg {
			t.Fatalf("expected post-rename hook on active reference seg %q, got called=%v path=%q", activeRefSeg, buildHookCalled.Load(), buildHookPath)
		}
		if _, err := os.Stat(filepath.Join(refDir, activeRefSeg)); err != nil {
			t.Fatalf("cancelled duplicate reference build deleted active segment %q: %v", activeRefSeg, err)
		}
		if _, err := VerifyManifestFiles(refDir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyManifestFiles after cancelled reference build: %v", err)
		}
		assertPendingOutputsEmptyForDir(t, refDir)

		// (b) Reference-container compaction merge.
		mergeDir, cfg, selection, sources := referenceMergeFixture(t, "r1")
		progress1 := newHistoryCompactionProgress(cfg.Dataset, selection.fromTxNum, selection.toTxNum, len(selection.candidates))
		mergedRefs, err := compactStateDomainChangeReferenceHistoryRunContext(ctx, mergeDir, cfg, selection, sources, progress1)
		if err != nil {
			t.Fatalf("initial reference merge: %v", err)
		}
		if err := PublishManifest(mergeDir, NewManifest(1, 18, mergedRefs)); err != nil {
			t.Fatal(err)
		}
		activeMergedSeg := referenceBuildHistoryRef(t, mergedRefs).Path

		var mergeHookCalled atomic.Bool
		var mergeHookPath string
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			mergeHookCalled.Store(true)
			mergeHookPath = historyRef.Path
			return context.Canceled
		}
		progress2 := newHistoryCompactionProgress(cfg.Dataset, selection.fromTxNum, selection.toTxNum, len(selection.candidates))
		_, mergeErr := compactStateDomainChangeReferenceHistoryRunContext(ctx, mergeDir, cfg, selection, sources, progress2)
		testAfterHistorySegmentFinalizeHook = prevHook

		if !errors.Is(mergeErr, context.Canceled) {
			t.Fatalf("expected reference merge context.Canceled, got: %v", mergeErr)
		}
		if !mergeHookCalled.Load() || mergeHookPath != activeMergedSeg {
			t.Fatalf("expected post-rename hook on active merged seg %q, got called=%v path=%q", activeMergedSeg, mergeHookCalled.Load(), mergeHookPath)
		}
		if _, err := os.Stat(filepath.Join(mergeDir, activeMergedSeg)); err != nil {
			t.Fatalf("cancelled duplicate reference merge deleted active segment %q: %v", activeMergedSeg, err)
		}
		if _, err := VerifyManifestFiles(mergeDir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyManifestFiles after cancelled reference merge: %v", err)
		}
		assertPendingOutputsEmptyForDir(t, mergeDir)

		// (c) Unmanifested surviving peer holding ONLY a parent pendingOutputScope pin
		// (absent from ALL manifests!) must still survive a failing duplicate reference
		// build AND reference compaction merge, proving peer-pin + parent-handoff independently!
		peerDir := t.TempDir()
		peerCtx, releasePeer := withPendingOutputScope(ctx, peerDir)
		peerRefs, _, err := BuildStateHistoryReferenceTrioReadContext(peerCtx, view, peerDir, 1, 12, 1, 4, relPath, etl.Options{}, 0)
		if err != nil {
			releasePeer()
			t.Fatalf("unmanifested surviving peer reference build: %v", err)
		}
		peerSegPath := referenceBuildHistoryRef(t, peerRefs).Path
		// Confirm NO manifest exists in peerDir, yet peerCtx's parent scope received the pin.
		if _, statErr := os.Stat(filepath.Join(peerDir, ManifestFile)); !os.IsNotExist(statErr) {
			releasePeer()
			t.Fatalf("expected no manifest in peerDir, got err=%v", statErr)
		}
		if !isPendingSnapshotOutput(peerDir, peerSegPath) {
			releasePeer()
			t.Fatalf("expected parent scope handoff to pin %q after reference build", peerSegPath)
		}
		var peerHookCalled atomic.Bool
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			peerHookCalled.Store(true)
			return context.Canceled
		}
		_, _, dupErr := BuildStateHistoryReferenceTrioReadContext(ctx, view, peerDir, 1, 12, 1, 4, relPath, etl.Options{}, 0)
		testAfterHistorySegmentFinalizeHook = prevHook
		if !errors.Is(dupErr, context.Canceled) || !peerHookCalled.Load() {
			releasePeer()
			t.Fatalf("expected cancelled duplicate build against unmanifested peer: err=%v hook=%v", dupErr, peerHookCalled.Load())
		}
		if _, err := os.Stat(filepath.Join(peerDir, peerSegPath)); err != nil {
			releasePeer()
			t.Fatalf("cancelled duplicate reference build deleted unmanifested peer's pinned output %q: %v", peerSegPath, err)
		}
		releasePeer()
		assertPendingOutputsEmptyForDir(t, peerDir)
	})

	// Codex #7: True byte-identical A -> B -> A restoration exercises final locked decision safely.
	t.Run("true_byte_identical_A_B_A_restoration_preserves_active_and_only_removes_A_retired", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x75)
		refsP := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refsQ := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
		refsR := writeStorageRoutingTestSegment(t, dir, 3, 3, storageRoutingTestChange(3, owner, storageRoutingTestSlot(3), "v3"))

		// Manifest A: P is active, R is retired.
		mA := NewManifest(1, 1, refsP)
		mA.Generation = 1
		mA.Retired = append([]SegmentRef(nil), refsR...)
		if err := PublishManifest(dir, mA); err != nil {
			t.Fatal(err)
		}
		rawA, err := os.ReadFile(filepath.Join(dir, ManifestFile))
		if err != nil {
			t.Fatal(err)
		}

		// Manifest B: Q is active, P is retired (the ABA trap target).
		mB := NewManifest(2, 2, refsQ)
		mB.Generation = 2
		mB.Retired = append([]SegmentRef(nil), refsP...)

		// Transition A -> B -> exact byte-identical A inside verifyActive.
		// Because retired prune takes one single-read snapshot of A before verifyActive,
		// it inspects ONLY A (never selecting B's retired P), confirms digest(A)==digest(A),
		// excludes liveActive(A)={P}, and deletes ONLY R while preserving every file of P.
		var transitioned atomic.Bool
		res, err := PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, func(_ context.Context, d string, m *Manifest) error {
			transitioned.Store(true)
			if err := PublishManifest(d, mB); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(d, ManifestFile), rawA, 0o644)
		})
		if err != nil {
			t.Fatalf("PruneRetiredSegmentFilesContextWithVerifier(A->B->A): %v", err)
		}
		if !transitioned.Load() {
			t.Fatal("verifyActive callback did not execute during A->B->A test")
		}
		if res.FilesDeleted != len(refsR) {
			t.Fatalf("expected only R (%d files) deleted after A->B->A, got %+v", len(refsR), res)
		}
		for _, ref := range refsP {
			if _, err := os.Stat(filepath.Join(dir, ref.Path)); err != nil {
				t.Fatalf("active segment %q in A deleted across A->B->A: %v", ref.Path, err)
			}
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyManifestFiles failed after A->B->A: %v", err)
		}
	})

	// Codex #8: verifyPhysicalSegmentRefsExist rejects missing, wrong size, directory, and symlink.
	t.Run("verifyPhysicalSegmentRefsExist_rejects_missing_wrong_size_dir_and_symlink", func(t *testing.T) {
		dir := t.TempDir()
		payload := []byte("0123456789abcdef")
		regRel := "history/valid-regular.seg"
		regAbs := filepath.Join(dir, regRel)
		if err := os.MkdirAll(filepath.Dir(regAbs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(regAbs, payload, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{{Path: regRel, Size: uint64(len(payload))}}); err != nil {
			t.Fatalf("valid regular file rejected: %v", err)
		}
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{{Path: regRel, Size: uint64(len(payload) + 1)}}); err == nil {
			t.Fatal("expected wrong size to be rejected")
		}
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{{Path: "history/does-not-exist.seg", Size: 16}}); err == nil {
			t.Fatal("expected missing file to be rejected")
		}
		dirRel := "history/subdir-not-file.seg"
		if err := os.MkdirAll(filepath.Join(dir, dirRel), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{{Path: dirRel, Size: 0}}); err == nil {
			t.Fatal("expected directory to be rejected")
		}
		symRel := "history/symlink-to-regular.seg"
		if err := os.Symlink(regAbs, filepath.Join(dir, symRel)); err != nil {
			t.Fatal(err)
		}
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{{Path: symRel, Size: uint64(len(payload))}}); err == nil {
			t.Fatal("expected symlink to be rejected")
		}
	})

	// Codex #9 (P3-1): Metadata coalescing partial failure after 1+ pinned shard cleans up unreferenced shard.
	t.Run("metadata_coalescing_partial_failure_cleans_up_earlier_pinned_shard", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		var histRefs []SegmentRef
		const totalSources = 11
		for tx := uint64(1); tx <= totalSources; tx++ {
			if err := rawdb.WriteStateTxRange(db, tx, common.Hash{byte(tx)}, tx, tx); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateDomainChange(db, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.Address{0x41, byte(tx)},
				Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte(fmt.Sprintf("meta-%d", tx)),
				PrevExists: true, Prev: []byte{byte(tx)},
			}); err != nil {
				t.Fatal(err)
			}
			built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, fmt.Sprintf("history/state-domain-change-coal-%02d.seg", tx))
			if err != nil {
				t.Fatal(err)
			}
			histRefs = append(histRefs, built...)
		}
		m := NewManifest(1, totalSources, histRefs)
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		// Build one small metadata routing page per source (11 small pages).
		for i := 0; i < totalSources; i++ {
			m = addMetadataRouting(t, dir, m, 1)
		}
		// Mark page index 2 as a full-size separator so group 1 coalesces pages [0,1]
		// into a newly built & pinned shard, then group 2 starts at page 3 and fails
		// reading corrupted page 4!
		var metaIndices []int
		for idx, ref := range m.Segments {
			if ref.Kind == SegmentMetadataHistoryRouting {
				metaIndices = append(metaIndices, idx)
			}
		}
		if len(metaIndices) != totalSources {
			t.Fatalf("expected %d metadata routing pages, got %d", totalSources, len(metaIndices))
		}
		m.Segments[metaIndices[2]].Rows = metadataRoutingMaxShardSources
		corruptRef := m.Segments[metaIndices[4]]
		corruptBytes, err := os.ReadFile(filepath.Join(dir, corruptRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		corruptBytes[len(corruptBytes)-1] ^= 0xff
		if err := os.WriteFile(filepath.Join(dir, corruptRef.Path), corruptBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		knownRoutes := make(map[string]struct{}, len(metaIndices))
		for _, idx := range metaIndices {
			knownRoutes[m.Segments[idx].Path] = struct{}{}
		}

		cctx, releaseParent := withPendingOutputScope(ctx, dir)
		defer releaseParent()
		_, _, coalErr := coalesceMetadataHistoryRoutingContext(cctx, dir, m, 4, 20, time.Minute)
		if coalErr == nil {
			t.Fatal("expected coalesceMetadataHistoryRoutingContext to fail on corrupt page 4")
		}
		// Confirm the unreferenced coalesced shard built for group 1 was cleaned up
		// (i.e. cleanupBuilt released its local pins before removeUnreferencedBuiltRoutingFile).
		entries, err := os.ReadDir(filepath.Join(dir, "history"))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "metadata-routing-") && strings.HasSuffix(entry.Name(), ".route") {
				rel := "history/" + entry.Name()
				if _, existed := knownRoutes[rel]; !existed {
					t.Fatalf("partial-failure coalescing leaked unreferenced routing shard %q", rel)
				}
			}
		}
		releaseParent()
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// Codex #10 (P3-3): PruneToManifest evicts warmed account, storage, AND auxiliary routing pages.
	t.Run("PruneToManifest_evicts_warmed_account_storage_and_auxiliary_routing_pages", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x76)
		acctChange := &rawdb.StateDomainChange{
			BlockNum: 1, BlockHash: common.Hash{1}, TxNum: 1, Seq: 0,
			FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, PrevExists: true, Prev: []byte("acct-p3"),
		}
		storChange := storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "slot-p3")
		storChange.Seq = 1
		auxKey := []byte("delegation-key-p3")
		auxChange := &rawdb.StateDomainChange{
			BlockNum: 1, BlockHash: common.Hash{1}, TxNum: 1, Seq: 2,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress,
			Generation: 0, Domain: kvdomains.SystemDelegation, Key: auxKey,
			PrevExists: true, Prev: []byte("aux-p3"),
		}
		histRefs := writeStorageRoutingTestSegment(t, dir, 1, 1, acctChange, storChange, auxChange)
		if err := PublishManifest(dir, NewManifest(1, 1, histRefs)); err != nil {
			t.Fatal(err)
		}
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		acctRef, ok, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, m, 1, accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}, defaultAccountRoutingShardPolicy(), true)
		if err != nil || !ok {
			t.Fatalf("buildAccountHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}
		storRef, ok, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 1, storageRoutingIdleDictionaryKeys, storageRoutingShardPolicy{maxSources: 1, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !ok {
			t.Fatalf("buildStorageHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}
		auxRef, ok, err := buildAuxKVHistoryRoutingWithPolicy(ctx, dir, m, 1, hashedRoutingIdleDictionaryKeys, auxKVRoutingShardPolicy{maxSources: 1, targetRows: 1000, targetBytes: 1 << 20}, true)
		if err != nil || !ok {
			t.Fatalf("buildAuxKVHistoryRoutingWithPolicy: ok=%v err=%v", ok, err)
		}

		cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer cache.Close()

		acctLookup, err := cache.acquireAccountRouting(ctx, dir, acctRef)
		if err != nil {
			t.Fatal(err)
		}
		defer acctLookup.Close()
		storLookup, err := cache.acquireStorageRouting(ctx, dir, storRef)
		if err != nil {
			t.Fatal(err)
		}
		defer storLookup.Close()
		auxLookup, err := cache.acquireAuxKVRouting(ctx, dir, auxRef)
		if err != nil {
			t.Fatal(err)
		}
		defer auxLookup.Close()

		acctLookupKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
		if _, _, _, err := acctLookup.lookup(ctx, acctLookupKey); err != nil {
			t.Fatalf("acct lookup: %v", err)
		}
		storLookupKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, storageRoutingTestSlot(1))
		if _, _, _, err := storLookup.lookup(ctx, storageHistoryRoutingKeyHash(storLookupKey)); err != nil {
			t.Fatalf("stor lookup: %v", err)
		}
		auxLookupKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemDelegation, auxKey)
		if _, _, _, err := auxLookup.lookup(ctx, auxKVHistoryRoutingKeyHash(auxLookupKey)); err != nil {
			t.Fatalf("aux lookup: %v", err)
		}

		pageCounts := func() (int, int, int) {
			cache.accPageMu.Lock()
			a := len(cache.accDirPages.items) + len(cache.accLeafPages.items)
			cache.accPageMu.Unlock()
			cache.storPageMu.Lock()
			s := len(cache.storDirPages.items) + len(cache.storLeafPages.items)
			cache.storPageMu.Unlock()
			cache.auxPageMu.Lock()
			x := len(cache.auxDirPages.items) + len(cache.auxLeafPages.items)
			cache.auxPageMu.Unlock()
			return a, s, x
		}

		a0, s0, x0 := pageCounts()
		if a0 == 0 || s0 == 0 || x0 == 0 {
			t.Fatalf("expected all 3 routing page caches warmed, got acc=%d stor=%d aux=%d", a0, s0, x0)
		}

		// PruneToManifest with ONLY acctRef active must retain account pages while
		// evicting obsolete storage and auxiliary routing pages.
		cache.PruneToManifest(&Manifest{Segments: []SegmentRef{acctRef}})
		a1, s1, x1 := pageCounts()
		if a1 == 0 || s1 != 0 || x1 != 0 {
			t.Fatalf("partial PruneToManifest page counts: acc=%d stor=%d aux=%d, want acc>0 stor=0 aux=0", a1, s1, x1)
		}

		// Clear descriptor entry manually while leaving warmed account page in place,
		// then call PruneToManifest(emptyManifest) to prove early return checks page occupancy!
		cache.mu.Lock()
		for _, elem := range cache.accEntries {
			_ = cache.removeAccElemLocked(elem)
		}
		cache.mu.Unlock()
		cache.PruneToManifest(&Manifest{})
		a2, s2, x2 := pageCounts()
		if a2 != 0 || s2 != 0 || x2 != 0 {
			t.Fatalf("empty PruneToManifest left stale pages: acc=%d stor=%d aux=%d", a2, s2, x2)
		}

		// Re-warm all three on a fresh cache and verify PruneToManifest(nil) clears all 3.
		cacheNil := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer cacheNil.Close()
		al, err := cacheNil.acquireAccountRouting(ctx, dir, acctRef)
		if err != nil {
			t.Fatalf("acquireAccountRouting(cacheNil): %v", err)
		}
		sl, err := cacheNil.acquireStorageRouting(ctx, dir, storRef)
		if err != nil {
			t.Fatalf("acquireStorageRouting(cacheNil): %v", err)
		}
		xl, err := cacheNil.acquireAuxKVRouting(ctx, dir, auxRef)
		if err != nil {
			t.Fatalf("acquireAuxKVRouting(cacheNil): %v", err)
		}
		defer al.Close()
		defer sl.Close()
		defer xl.Close()
		if _, _, _, err := al.lookup(ctx, acctLookupKey); err != nil {
			t.Fatalf("acct lookup(cacheNil): %v", err)
		}
		if _, _, _, err := sl.lookup(ctx, storageHistoryRoutingKeyHash(storLookupKey)); err != nil {
			t.Fatalf("stor lookup(cacheNil): %v", err)
		}
		if _, _, _, err := xl.lookup(ctx, auxKVHistoryRoutingKeyHash(auxLookupKey)); err != nil {
			t.Fatalf("aux lookup(cacheNil): %v", err)
		}
		cacheNil.PruneToManifest(nil)
		cacheNil.accPageMu.Lock()
		na := len(cacheNil.accDirPages.items) + len(cacheNil.accLeafPages.items)
		cacheNil.accPageMu.Unlock()
		cacheNil.storPageMu.Lock()
		ns := len(cacheNil.storDirPages.items) + len(cacheNil.storLeafPages.items)
		cacheNil.storPageMu.Unlock()
		cacheNil.auxPageMu.Lock()
		nx := len(cacheNil.auxDirPages.items) + len(cacheNil.auxLeafPages.items)
		cacheNil.auxPageMu.Unlock()
		if na != 0 || ns != 0 || nx != 0 {
			t.Fatalf("PruneToManifest(nil) left stale pages: acc=%d stor=%d aux=%d", na, ns, nx)
		}
		// P3-2: Uninitialized zero-value ImmutableReadCache must not panic on PruneToManifest.
		var zeroCache ImmutableReadCache
		zeroCache.PruneToManifest(&Manifest{})
		zeroCache.PruneToManifest(nil)
	})

	// P2-4: First-time staging registration during verifyActive defers unstaged deletion of incomplete history trio.
	t.Run("first_time_staging_binding_during_verifyActive_defers_unstaged_deletion", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x77)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "v2"))
		// Place an INCOMPLETE retired history trio (only the .seg, no companions):
		// unstaged prune would delete it directly, whereas staged prune preserves it.
		var orphanRetiredSeg SegmentRef
		for _, r := range refs1 {
			if r.Kind == SegmentHistory {
				orphanRetiredSeg = r
			}
		}
		m := NewManifest(2, 2, refs2)
		m.Retired = []SegmentRef{orphanRetiredSeg}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		root := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		identity := rawdb.HistoryStagingIdentity{Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{2}, NetworkID: 1, SourceID: [32]byte{4}, TargetID: [32]byte{5}}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(abs)) })

		// Directory starts UNBOUND; register first-time staging binding mid-verifyActive!
		pruneRes, err := PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, func(_ context.Context, d string, _ *Manifest) error {
			return BindHistoryStagingColdRetention(d, staging)
		})
		if err != nil {
			t.Fatalf("PruneRetiredSegmentFilesContextWithVerifier: %v", err)
		}
		if !pruneRes.DeferredForStaging || pruneRes.FilesDeleted != 0 {
			t.Fatalf("expected unstaged prune to defer when first-time staging binding occurred during verifyActive, got %+v", pruneRes)
		}
		if _, err := os.Stat(filepath.Join(dir, orphanRetiredSeg.Path)); err != nil {
			t.Fatalf("incomplete retired history file deleted despite first-time staging binding: %v", err)
		}
	})

	// P2-5: Concurrent legacy compressed writers for identical logical range never collide on .cbtmp.
	t.Run("legacy_compressed_history_writer_uses_unique_scratch_files", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x78)
		changes := []*rawdb.StateDomainChange{
			storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "legacy-v1"),
		}
		ref := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        1,
			ToTxNum:          1,
			AggregationSteps: 1,
			Path:             stateDomainChangeHistorySegmentPath(1, 1),
		}
		const workers = 4
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _, _, err := writeStateDomainChangeBinaryCompressedSegmentFiles(dir, ref, changes)
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent writeStateDomainChangeBinaryCompressedSegmentFiles failed: %v", err)
			}
		}
		entries, err := os.ReadDir(filepath.Join(dir, "history"))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".history-cbtmp-") || strings.HasSuffix(entry.Name(), ".cbtmp") {
				t.Fatalf("stale scratch artifact left behind: %q", entry.Name())
			}
		}
	})

	// P1-4: Signed catalog publication pins manifest segments against concurrent
	// complete-manifest replacement + failed-build cleanup until immutable manifest installs.
	t.Run("signed_catalog_publication_protects_segments_against_concurrent_failed_build_cleanup", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x79)
		refsP := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "cat-v1"))
		refsQ := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "cat-v2"))
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x44}).Hex(), ForkConfigHash: checksumBytes([]byte("p1-4-chain"))}
		if err := PublishManifest(dir, NewManifestForChain(1, 1, refsP, chain)); err != nil {
			t.Fatal(err)
		}
		var segP SegmentRef
		for _, r := range refsP {
			if r.Kind == SegmentHistory {
				segP = r
			}
		}

		// Simulate Codex P1-4: after PublishSignedSnapshotCatalog captures & verifies
		// manifest containing P, but BEFORE immutable published manifest is installed,
		// a complete-manifest replacement removes P from both Segments and Retired,
		// and a failed duplicate builder calls removeUnreferencedBuiltRoutingFile(dir, nil, segP).
		var hookCalled atomic.Bool
		prevHook := testBeforePublishImmutableCatalogHook
		testBeforePublishImmutableCatalogHook = func(d string, _ *Manifest) {
			hookCalled.Store(true)
			replaced := NewManifestForChain(2, 2, refsQ, chain)
			replaced.Generation = 5
			if err := PublishManifest(d, replaced); err != nil {
				t.Errorf("concurrent complete-manifest replacement failed: %v", err)
				return
			}
			removeUnreferencedBuiltRoutingFile(d, nil, segP)
		}
		defer func() { testBeforePublishImmutableCatalogHook = prevHook }()

		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		catalog, err := PublishSignedSnapshotCatalog(dir, privKey)
		if err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
		}
		if catalog == nil || !hookCalled.Load() {
			t.Fatalf("expected catalog publication and P1-4 hook execution, catalog=%v hookCalled=%v", catalog != nil, hookCalled.Load())
		}
		assertPendingOutputsEmptyForDir(t, dir)
		if _, err := os.Stat(filepath.Join(dir, segP.Path)); err != nil {
			t.Fatalf("concurrent failed-build cleanup deleted segment %q needed by in-flight catalog: %v", segP.Path, err)
		}
		if _, _, err := VerifySignedSnapshotCatalog(dir, chain, []ed25519.PublicKey{pubKey}); err != nil {
			t.Fatalf("VerifySignedSnapshotCatalog failed after P1-4 race: %v", err)
		}
	})
}

// --- Round-7 Comprehensive Regression & Hardening Tests ---

type panicOnColdGCIteratorDB struct {
	*pebbledb.Database
	panicOnIter atomic.Bool
}

func (d *panicOnColdGCIteratorDB) NewIterator(prefix, start []byte) ethdb.Iterator {
	if d.panicOnIter.Load() {
		panic("injected-cold-gc-iterator-panic")
	}
	return d.Database.NewIterator(prefix, start)
}

func TestStorage11_12_Round7_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// Codex #1 (P1-1): Staged stale-compaction rejection preserves binding.ready == true
	// so subsequent AcquireHistoryStagingPublicationRead succeeds cleanly.
	t.Run("staged_stale_compaction_rejection_preserves_staging_readiness", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x81)
		var allLeafRefs []SegmentRef
		for tx := uint64(1); tx <= 4; tx++ {
			leaf := writeStorageRoutingTestSegment(t, dir, tx, tx, storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), fmt.Sprintf("staged-v%d", tx)))
			allLeafRefs = append(allLeafRefs, leaf...)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x51}).Hex(), ForkConfigHash: checksumBytes([]byte("p1-1-staged"))}
		if err := PublishManifest(dir, NewManifestForChain(1, 4, allLeafRefs, chain)); err != nil {
			t.Fatal(err)
		}

		root := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		identity := rawdb.HistoryStagingIdentity{Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0x51}, NetworkID: 1, SourceID: [32]byte{11}, TargetID: [32]byte{12}}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(abs)) })
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatalf("BindHistoryStagingColdRetention: %v", err)
		}

		initManifest, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		widerCands := historyCompactionCandidates(initManifest, cfg)
		widerSel, ok := selectHistoryCompactionCandidatesRunAtLeast(widerCands, 4, 4)
		if !ok {
			t.Fatal("failed to select wider [1,4] candidates")
		}

		// Pause Compactor A ([1,2]) after finalizing, concurrently publish wider [1,4]
		// via coordinated staging publication (acquiring the staging publication gate &
		// rebinding cold dependencies), then let A resume and get rejected by target validation.
		var widerPublished atomic.Bool
		var widerErr error
		prevHook := testAfterHistorySegmentFinalizeHook
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			if historyRef.FromTxNum == 1 && historyRef.ToTxNum == 2 && widerPublished.CompareAndSwap(false, true) {
				widerRefs, err := compactStateDomainChangeBinaryHistoryRunContext(ctx, dir, cfg, widerSel)
				if err != nil {
					widerErr = err
					return nil
				}
				bound, ok := historyStagingRetentionFor(dir)
				if !ok {
					widerErr = errors.New("missing staging binding")
					return nil
				}
				relPub, err := bound.publication.acquireWrite(ctx)
				if err != nil {
					widerErr = err
					return nil
				}
				defer relPub()
				bound.mu.Lock()
				defer bound.mu.Unlock()
				_, widerErr = NewAggregator(dir).integrateWithPhysicalCheckCoordinatedAndSync(
					1, 4, widerRefs, syncSnapshotDir, true, nil,
					func(merged *Manifest) error {
						return reconcileHistoryStagingColdDependencies(ctx, dir, merged, staging)
					},
				)
			}
			return nil
		}
		defer func() { testAfterHistorySegmentFinalizeHook = prevHook }()

		if _, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}); err == nil {
			t.Fatal("expected staged stale narrow compaction [1,2] to fail closed after [1,4] published")
		}
		if !widerPublished.Load() || widerErr != nil {
			t.Fatalf("wider staged publish failed: published=%v err=%v", widerPublished.Load(), widerErr)
		}
		// Staging readiness MUST remain intact so AcquireHistoryStagingPublicationRead succeeds!
		relRead, err := AcquireHistoryStagingPublicationRead(ctx, dir)
		if err != nil {
			t.Fatalf("AcquireHistoryStagingPublicationRead failed after rejected staged compaction: %v", err)
		}
		relRead()
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// Codex #2 (P1-2): Narrow stale cold-builder / Aggregator.Build [1,2] rejected after wider [1,4] published.
	t.Run("narrow_history_publication_rejected_after_wider_active_range", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x82)
		wideChanges := []*rawdb.StateDomainChange{
			storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "w1"),
			storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "w2"),
			storageRoutingTestChange(3, owner, storageRoutingTestSlot(3), "w3"),
			storageRoutingTestChange(4, owner, storageRoutingTestSlot(4), "w4"),
		}
		narrowChanges := wideChanges[:2]
		wideRefs := writeStorageRoutingTestSegment(t, dir, 1, 4, wideChanges...)
		narrowRefs := writeStorageRoutingTestSegment(t, dir, 1, 2, narrowChanges...)

		// Wider runner B publishes [1,4] first.
		agg := NewAggregator(dir)
		baseM, err := agg.integrateWithPhysicalCheck(1, 4, wideRefs)
		if err != nil {
			t.Fatalf("publish wider [1,4]: %v", err)
		}

		// Narrow runner A (starting from nil / pre-B manifest) attempts to integrate [1,2].
		// Must be rejected at the common locked integration boundary!
		if _, err := agg.integrateWithManifestValidated(1, 2, narrowRefs, nil, func(*Manifest) error {
			return verifyAndSyncPhysicalSegmentRefs(dir, narrowRefs)
		}); err == nil {
			t.Fatal("expected narrow [1,2] integration to be rejected when wider [1,4] is active")
		}
		if _, err := agg.integrateWithPhysicalCheck(1, 2, narrowRefs); err == nil {
			t.Fatal("expected integrateWithPhysicalCheck([1,2]) to fail closed against active [1,4]")
		}

		live, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if live.Generation != baseM.Generation || live.VisibleTxEnd != 4 {
			t.Fatalf("manifest changed after rejected narrow build: gen=%d want %d, visibleEnd=%d", live.Generation, baseM.Generation, live.VisibleTxEnd)
		}
		if _, err := VerifyLoadedManifestFiles(dir, live, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles failed: %v", err)
		}
	})

	// Codex #3 (P1-3): V7->V8 migration preserves live & published V7 companion on failure,
	// isolates paths across HistoryStagingResetEpoch, and direct companion overwrite refuses different bytes.
	t.Run("v7_to_v8_migration_preserves_live_and_published_v7_companion_on_failure", func(t *testing.T) {
		t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
		dir := t.TempDir()
		owner := coldBuilderOwner(0x83)
		change := storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v7-v8-immut")
		// Build a current V6+V8 trio first, then downgrade ONLY its .idx to unpaged V7
		// so the .seg is 100% current V6 compressed bytes while the .idx triggers V7->V8 migration!
		trio := writeStorageRoutingTestSegment(t, dir, 1, 1, change)
		var segRef, idxRef, accRef SegmentRef
		for _, r := range trio {
			switch r.Kind {
			case SegmentHistory:
				segRef = r
			case SegmentInverted:
				idxRef = r
			case SegmentAccessor:
				accRef = r
			}
		}
		// Build an unpaged V7 index directly for tx=1 at idxRef.Path.
		v2Idx, v2IdxName, err := createStateDomainChangeBinaryTempFile(dir, idxRef.Path)
		if err != nil {
			t.Fatal(err)
		}
		if err := writeStateDomainChangeBinaryHeaderTo(v2Idx, stateDomainChangeBinaryIndexMagic, 1, 1, 1); err != nil {
			v2Idx.Close()
			os.Remove(v2IdxName)
			t.Fatal(err)
		}
		var entry [stateDomainChangeBinaryIndexEntrySize]byte
		binary.BigEndian.PutUint64(entry[0:8], 1)
		binary.BigEndian.PutUint64(entry[8:16], stateDomainChangeBinaryTxRangeTableStart(stateDomainChangeBinaryVersionV6)+8+stateDomainChangeBinaryTxRangeSize)
		binary.BigEndian.PutUint64(entry[16:24], 0)
		binary.BigEndian.PutUint64(entry[24:32], 1)
		if _, err := v2Idx.Write(entry[:]); err != nil {
			v2Idx.Close()
			os.Remove(v2IdxName)
			t.Fatal(err)
		}
		v7File, v7Name, err := rewriteStateDomainChangeBinaryIndexV7UnpagedContext(ctx, v2Idx, v2IdxName)
		if err != nil {
			v2Idx.Close()
			os.Remove(v2IdxName)
			t.Fatal(err)
		}
		v7Size, v7Sum, err := closeAndHashStateDomainChangeBinaryTemp(v7File, v7Name)
		if err != nil {
			os.Remove(v7Name)
			t.Fatal(err)
		}
		if err := os.Rename(v7Name, filepath.Join(dir, idxRef.Path)); err != nil {
			t.Fatal(err)
		}
		idxRef.Size = v7Size
		idxRef.Checksum = v7Sum

		// Publish manifest (with non-zero HistoryStagingResetEpoch=2) AND signed snapshot catalog!
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x53}).Hex(), ForkConfigHash: checksumBytes([]byte("p1-3-v7-v8"))}
		m := NewManifestForChain(1, 1, []SegmentRef{segRef, accRef, idxRef}, chain)
		m.HistoryStagingResetEpoch = 2
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(v7): %v", err)
		}
		origV7IdxBytes, err := os.ReadFile(filepath.Join(dir, idxRef.Path))
		if err != nil {
			t.Fatal(err)
		}

		// Verify direct publishStateDomainChangeBinaryFinal refuses to overwrite the active/published
		// idxRef.Path with different bytes!
		diffTmp, err := os.CreateTemp(dir, ".diff-idx-*.tmp")
		if err != nil {
			t.Fatal(err)
		}
		diffBytes := []byte("different-companion-bytes")
		if _, err := diffTmp.Write(diffBytes); err != nil {
			t.Fatal(err)
		}
		diffTmp.Close()
		defer os.Remove(diffTmp.Name())
		if _, err := publishStateDomainChangeBinaryFinal(dir, idxRef, diffTmp.Name(), uint64(len(diffBytes)), checksumBytes(diffBytes), false); err == nil {
			t.Fatal("expected publishStateDomainChangeBinaryFinal to refuse overwriting active/published immutable companion with different bytes")
		}

		// Inject failure right after migrated .seg finalizes (before manifest commit).
		prevHook := testAfterHistorySegmentFinalizeHook
		testAfterHistorySegmentFinalizeHook = func(_ string, historyRef SegmentRef) error {
			if !strings.Contains(historyRef.Path, "history-staging-epoch-2/") {
				return fmt.Errorf("migrated path %q missing reset-epoch isolation", historyRef.Path)
			}
			if historyRef.Path == segRef.Path {
				return fmt.Errorf("migrated path %q collided with active source %q", historyRef.Path, segRef.Path)
			}
			return context.Canceled
		}
		_, migErr := MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx})
		testAfterHistorySegmentFinalizeHook = prevHook
		if !errors.Is(migErr, context.Canceled) {
			t.Fatalf("expected injected migration failure context.Canceled, got: %v", migErr)
		}

		// Original live & published V7 .idx MUST be byte-for-byte untouched and catalog valid!
		afterV7IdxBytes, err := os.ReadFile(filepath.Join(dir, idxRef.Path))
		if err != nil {
			t.Fatalf("V7 index missing after failed migration: %v", err)
		}
		if !bytes.Equal(origV7IdxBytes, afterV7IdxBytes) {
			t.Fatal("failed V7->V8 migration mutated live/published V7 index bytes in place")
		}
		if _, _, err := VerifySignedSnapshotCatalog(dir, chain, []ed25519.PublicKey{pubKey}); err != nil {
			t.Fatalf("signed V7 snapshot catalog broken after failed migration: %v", err)
		}

		// Now run MigrateHistoryV7 to completion and verify BOTH live V8 manifest AND older published V7 catalog remain valid!
		res, err := MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx})
		if err != nil || res.MigratedTrios != 1 {
			t.Fatalf("MigrateHistoryV7 completion: res=%+v err=%v", res, err)
		}
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyManifestFiles after V8 migration: %v", err)
		}
		if _, _, err := VerifySignedSnapshotCatalog(dir, chain, []ed25519.PublicKey{pubKey}); err != nil {
			t.Fatalf("older signed V7 catalog invalidated by V8 migration: %v", err)
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// Codex #4 (P2-1): Recovered panic inside staged WithColdGCLease leaves deleting[dir] empty
	// so subsequent Pin and beginPendingSnapshotBuild never hang.
	t.Run("recovered_panic_inside_staged_WithColdGCLease_clears_deleting_reservation", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x84)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "gc-p1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "gc-p2"))
		m := NewManifest(2, 2, refs2)
		m.Retired = append([]SegmentRef(nil), refs1...)
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		root := t.TempDir()
		baseHot, err := pebbledb.New(filepath.Join(root, "hot"), 16, 16, "", false, pebbledb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer baseHot.Close()
		hot := &panicOnColdGCIteratorDB{Database: baseHot}
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		identity := rawdb.HistoryStagingIdentity{Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0x54}, NetworkID: 1, SourceID: [32]byte{14}, TargetID: [32]byte{15}}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(abs)) })
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatalf("BindHistoryStagingColdRetention: %v", err)
		}

		// Arm iterator panic so WithColdGCLease -> canGCColdLocked panics mid-deletion!
		hot.panicOnIter.Store(true)
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _ = PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, func(context.Context, string, *Manifest) error { return nil })
		}()
		hot.panicOnIter.Store(false)
		if recovered != "injected-cold-gc-iterator-panic" {
			t.Fatalf("expected recovered iterator panic, got: %v", recovered)
		}
		assertPendingOutputsEmptyForDir(t, dir)

		// Verify Pin(retiredPath) and beginPendingSnapshotBuild(dir) succeed immediately (no hang!).
		done := make(chan struct{})
		go func() {
			scope := newPendingOutputScope(dir)
			scope.Pin(refs1[0].Path)
			endBuild := beginPendingSnapshotBuild(dir)
			endBuild()
			scope.Release()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Pin / beginPendingSnapshotBuild hung after recovered WithColdGCLease panic")
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// Codex #5 & #6 (P2-1 & P2-2): Synchronous disposal completion on ctx cancel,
	// concurrent OnePass(Background) vs Stop() shutdown fence on Prepare()-only
	// runner, committed-latest retry preserving newer history progress, plus
	// terminal prepared-output error recovering cleanly via rebuild.
	t.Run("prepared_latest_lifecycle_shutdown_and_terminal_missing_file_recovery", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		owner := coldBuilderOwner(0x85)
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("latest-acct")); err != nil {
			t.Fatal(err)
		}
		hash := writeColdBuilderCanonicalBlock(t, db, 10)
		head := seedTestMuHashHead(t, db, 10, 100, hash)
		chain := &coldBuilderChain{db: db, solidified: 5, canonicalHashes: map[uint64]common.Hash{10: head.BlockHash}}

		cfg := Config{
			Dir:               dir,
			Enabled:           true,
			LatestBuildBlocks: 1,
			HistoryWindow:     1000,
			BatchBlocks:       1,
		}
		runner := NewRunner(chain, cfg)
		if err := runner.Prepare(); err != nil {
			t.Fatalf("runner.Prepare: %v", err)
		}
		chain.solidified = 6

		// (a) Synchronous disposal wait: pause the async AfterFunc disposal
		// right AFTER detaching pendingLatest and BEFORE releasePending() runs;
		// prove CancelBusyHistoryObservation() synchronously waits for
		// releasePending() to complete before returning!
		lifeCtx, lifeCancel := context.WithCancel(ctx)
		built, deferred, err := runner.latestPassWithStatusContext(lifeCtx)
		if err != nil || built || !deferred {
			t.Fatalf("expected deferred prepared latest cut, got built=%v deferred=%v err=%v", built, deferred, err)
		}
		if !runner.hasPendingLatest() {
			t.Fatal("expected pendingLatest to be retained while waiting for solidification")
		}
		disposeEntered := make(chan struct{})
		releaseDispose := make(chan struct{})
		var disposeOnce sync.Once
		prevDisposeHook := testBeforeDisposePendingLatestHook
		testBeforeDisposePendingLatestHook = func(d string) {
			if d != dir {
				return
			}
			disposeOnce.Do(func() {
				close(disposeEntered)
				<-releaseDispose
			})
		}
		defer func() { testBeforeDisposePendingLatestHook = prevDisposeHook }()

		waitEntered := make(chan struct{})
		var waitOnce sync.Once
		prevWaitHook := testBeforeWaitPendingLatestDisposalHook
		testBeforeWaitPendingLatestDisposalHook = func(d string) {
			if d != dir {
				return
			}
			waitOnce.Do(func() { close(waitEntered) })
		}
		defer func() { testBeforeWaitPendingLatestDisposalHook = prevWaitHook }()

		var releaseDisposeOnce sync.Once
		releaseDisposeFn := func() { releaseDisposeOnce.Do(func() { close(releaseDispose) }) }
		defer releaseDisposeFn()

		lifeCancel()
		select {
		case <-disposeEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("AfterFunc watcher did not enter disposal")
		}
		// Watcher has detached pendingLatest=nil, but releasePending() has NOT run yet!
		cancelDone := make(chan struct{})
		go func() {
			runner.CancelBusyHistoryObservation()
			close(cancelDone)
		}()
		select {
		case <-waitEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("CancelBusyHistoryObservation did not enter waitPendingLatestDisposalsLocked")
		}
		// testBeforeWaitPendingLatestDisposalHook ran while holding runner.pendingLatestMu
		// right before Cond.Wait(). Acquiring runner.pendingLatestMu with a bound proves
		// CancelBusyHistoryObservation atomically released it into Cond.Wait()!
		disposingCh := make(chan int, 1)
		go func() {
			runner.pendingLatestMu.Lock()
			c := runner.pendingLatestDisposing
			runner.pendingLatestMu.Unlock()
			disposingCh <- c
		}()
		var disposingCount int
		select {
		case disposingCount = <-disposingCh:
		case <-time.After(3 * time.Second):
			releaseDisposeFn()
			t.Fatal("timed out acquiring runner.pendingLatestMu while watcher paused")
		}
		if disposingCount <= 0 {
			t.Fatalf("expected active pendingLatestDisposing > 0 while watcher is paused, got %d", disposingCount)
		}
		select {
		case <-cancelDone:
			t.Fatal("CancelBusyHistoryObservation returned BEFORE in-progress disposal finished releasePending()")
		default:
		}
		releaseDisposeFn()
		select {
		case <-cancelDone:
		case <-time.After(3 * time.Second):
			t.Fatal("CancelBusyHistoryObservation did not return after disposal completed")
		}
		testBeforeDisposePendingLatestHook = prevDisposeHook
		testBeforeWaitPendingLatestDisposalHook = prevWaitHook
		if runner.hasPendingLatest() {
			t.Fatal("expected CancelBusyHistoryObservation after ctx cancel to clear pendingLatest")
		}
		assertPendingOutputsEmptyForDir(t, dir)

		// (b) Concurrent OnePass(context.Background()) vs Stop() on a
		// Prepare()-only runner: Stop() returns immediately without deadlocking
		// on unstarted r.done AND fences the racing OnePass from installing a
		// preparedLatestCut after Stop() returns!
		runnerStopRace := NewRunner(chain, cfg)
		chain.solidified = 5
		if err := runnerStopRace.Prepare(); err != nil {
			t.Fatal(err)
		}
		chain.solidified = 6
		atSetPending := make(chan struct{})
		releaseSetPending := make(chan struct{})
		prevSetHook := testBeforeSetPendingLatestHook
		testBeforeSetPendingLatestHook = func(d string) {
			if d != dir {
				return
			}
			close(atSetPending)
			<-releaseSetPending
		}
		defer func() { testBeforeSetPendingLatestHook = prevSetHook }()

		passErrCh := make(chan error, 1)
		go func() {
			_, _, passErr := runnerStopRace.latestPassWithStatusContext(context.Background())
			passErrCh <- passErr
		}()
		select {
		case <-atSetPending:
		case <-time.After(5 * time.Second):
			t.Fatal("racing latestPassWithStatusContext did not reach setPendingLatest")
		}
		stopDone := make(chan error, 1)
		go func() { stopDone <- runnerStopRace.Stop() }()
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("prepare-only runner.Stop error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("prepare-only Runner.Stop() deadlocked waiting on unstarted r.done")
		}
		close(releaseSetPending)
		select {
		case passErr := <-passErrCh:
			if passErr == nil {
				t.Fatal("expected latestPassWithStatusContext to fail after concurrent Stop()")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("racing latestPassWithStatusContext did not exit after Stop()")
		}
		testBeforeSetPendingLatestHook = prevSetHook
		if runnerStopRace.hasPendingLatest() {
			t.Fatal("stopped Prepare()-only runner retained pendingLatest from concurrent OnePass(Background)")
		}
		assertPendingOutputsEmptyForDir(t, dir)

		// Zero-value Runner concurrent Start() vs Stop() must be race-free and non-deadlocking.
		for i := 0; i < 8; i++ {
			var zeroRunner Runner
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = zeroRunner.Start()
			}()
			go func() {
				defer wg.Done()
				_ = zeroRunner.Stop()
			}()
			wg.Wait()
		}

		// (c) Committed-latest retry preserves newer unrelated history progress (P2-2)
		// for BOTH StageSnapshotLatestBuild failure AND WriteManifestProgressStages failure!
		for _, failTarget := range []string{"latest_build_stage", "progress_stages"} {
			retryDir := t.TempDir()
			retryBaseDB := rawdb.NewMemoryDatabase()
			if err := rawdb.WriteStateAccountLatest(retryBaseDB, owner, []byte("latest-retry")); err != nil {
				t.Fatal(err)
			}
			retryHash := writeColdBuilderCanonicalBlock(t, retryBaseDB, 10)
			retryHead := seedTestMuHashHead(t, retryBaseDB, 10, 100, retryHash)
			// Explicitly seed non-zero Progress stages (History=10, Accessor=10, HotPrune=5)
			// so the committed latest manifest carries real stale values that WOULD regress
			// 20/20/15 back to 10/10/5 if replayed unconditionally!
			initHistRefs := writeStorageRoutingTestSegment(t, retryDir, 1, 10, storageRoutingTestChange(10, owner, storageRoutingTestSlot(1), "h10"))
			initManifest := NewManifest(1, 10, initHistRefs)
			initManifest.Progress = &Progress{
				HistoryBuildTxNum:  10,
				AccessorBuildTxNum: 10,
				HotPruneTxNum:      5,
			}
			if err := PublishManifest(retryDir, initManifest); err != nil {
				t.Fatal(err)
			}

			errStageInject := errors.New("injected stage write error")
			var failNextStage atomic.Bool
			retryDB := &failConditionalPutKVStore{
				KeyValueStore: retryBaseDB,
				shouldFail: func(key []byte) error {
					if !failNextStage.Load() {
						return nil
					}
					if failTarget == "latest_build_stage" && bytes.Contains(key, []byte(rawdb.StageSnapshotLatestBuild)) {
						failNextStage.Store(false)
						return errStageInject
					}
					if failTarget == "progress_stages" && bytes.Contains(key, []byte(rawdb.StageSnapshotLatest)) {
						failNextStage.Store(false)
						return errStageInject
					}
					return nil
				},
			}
			retryChain := &coldBuilderChain{db: retryDB, solidified: 10, canonicalHashes: map[uint64]common.Hash{10: retryHead.BlockHash}}
			retryRunner := NewRunner(retryChain, Config{
				Dir:               retryDir,
				Enabled:           true,
				LatestBuildBlocks: 1,
				HistoryWindow:     1000,
				BatchBlocks:       1,
			})
			failNextStage.Store(true)
			if _, _, err := retryRunner.latestPassWithStatusContext(ctx); !errors.Is(err, errStageInject) {
				t.Fatalf("[%s] expected injected stage write error on attempt 1, got: %v", failTarget, err)
			}
			// Pending output pins MUST already be released after manifest commit!
			assertPendingOutputsEmptyForDir(t, retryDir)
			committedManifest, err := LoadProductionManifest(retryDir)
			if err != nil {
				t.Fatalf("[%s] LoadProductionManifest after commit: %v", failTarget, err)
			}
			// Verify committedManifest genuinely carries non-zero initial values
			// (History=10, Accessor=100 from latest .bt, HotPrune=5) before advancing
			// (preventing a false-positive test where zero-valued rows are skipped!).
			if committedManifest.Progress == nil ||
				committedManifest.Progress.HistoryBuildTxNum != 10 ||
				committedManifest.Progress.AccessorBuildTxNum != 100 ||
				committedManifest.Progress.HotPruneTxNum != 5 {
				t.Fatalf("[%s] expected committedManifest.Progress 10/100/5 before advancing, got %+v", failTarget, committedManifest.Progress)
			}
			// Now simulate another pass advancing history=20, accessor=120, hotPrune=15 in both manifest and stage store!
			nextHistRefs := writeStorageRoutingTestSegment(t, retryDir, 11, 20, storageRoutingTestChange(20, owner, storageRoutingTestSlot(2), "h20"))
			advancedManifest, err := NewAggregator(retryDir).Integrate(1, 20, nextHistRefs)
			if err != nil {
				t.Fatalf("[%s] advance history manifest to 20: %v", failTarget, err)
			}
			advancedManifest.Progress.AccessorBuildTxNum = 120
			advancedManifest.Progress.HotPruneTxNum = 15
			advancedManifest.Generation++
			if err := PublishManifest(retryDir, advancedManifest); err != nil {
				t.Fatalf("[%s] publish advanced manifest with Accessor=120/HotPrune=15: %v", failTarget, err)
			}
			if err := WriteManifestProgressStages(retryBaseDB, advancedManifest.Progress); err != nil {
				t.Fatalf("[%s] persist advanced stages 20/120/15: %v", failTarget, err)
			}
			// Retry committed latest cut: MUST NOT re-integrate manifest AND MUST NOT regress
			// StageSnapshotHistory (20), StageSnapshotAccessor (120), or StageSnapshotHotPrune (15)!
			built, deferred, err := retryRunner.latestPassWithStatusContext(ctx)
			if err != nil || !built || deferred {
				t.Fatalf("[%s] retry publishPreparedLatest: built=%v deferred=%v err=%v", failTarget, built, deferred, err)
			}
			afterManifest, err := LoadProductionManifest(retryDir)
			if err != nil {
				t.Fatal(err)
			}
			if afterManifest.Generation != advancedManifest.Generation {
				t.Fatalf("[%s] committed latest retry re-integrated manifest: got gen %d, want %d (initial committed gen %d)",
					failTarget, afterManifest.Generation, advancedManifest.Generation, committedManifest.Generation)
			}
			for _, check := range []struct {
				stage rawdb.StageID
				want  uint64
			}{
				{rawdb.StageSnapshotHistory, 20},
				{rawdb.StageSnapshotAccessor, 120},
				{rawdb.StageSnapshotHotPrune, 15},
			} {
				row, exists, err := rawdb.ReadStageProgressRow(retryBaseDB, check.stage)
				if err != nil || !exists || row.BlockNum != check.want {
					t.Fatalf("[%s] committed latest retry regressed %s: row=%+v exists=%v err=%v (want %d)",
						failTarget, check.stage, row, exists, err, check.want)
				}
			}
			latestBuildRow, exists, err := rawdb.ReadStageProgressRow(retryBaseDB, rawdb.StageSnapshotLatestBuild)
			if err != nil || !exists || latestBuildRow.BlockNum != 10 {
				t.Fatalf("[%s] expected StageSnapshotLatestBuild=10 after retry, got row=%+v exists=%v err=%v",
					failTarget, latestBuildRow, exists, err)
			}
			_ = retryBaseDB.Close()
		}

		// (d) Test terminal physical missing-file error recovery (Codex #6):
		chain.solidified = 5
		runner2 := NewRunner(chain, cfg)
		if err := runner2.Prepare(); err != nil {
			t.Fatal(err)
		}
		chain.solidified = 6
		built, deferred, err = runner2.latestPassWithStatusContext(ctx)
		if err != nil || built || !deferred {
			t.Fatalf("runner2 prepare cut: built=%v deferred=%v err=%v", built, deferred, err)
		}
		runner2.pendingLatestMu.Lock()
		missingRel := runner2.pendingLatest.refs[0].Path
		runner2.pendingLatestMu.Unlock()
		if err := os.Remove(filepath.Join(dir, missingRel)); err != nil {
			t.Fatal(err)
		}
		chain.solidified = 10
		if _, _, err := runner2.latestPassWithStatusContext(ctx); !errors.Is(err, errPendingOutputPhysicalCheck) {
			t.Fatalf("expected errPendingOutputPhysicalCheck on missing prepared file, got: %v", err)
		}
		if runner2.hasPendingLatest() {
			t.Fatal("terminal physical error left stale prepared cut wedged in pendingLatest")
		}
		assertPendingOutputsEmptyForDir(t, dir)

		built, deferred, err = runner2.latestPassWithStatusContext(ctx)
		if err != nil || !built || deferred {
			t.Fatalf("expected subsequent pass after terminal error to rebuild & publish, got built=%v deferred=%v err=%v", built, deferred, err)
		}
		assertPendingOutputsEmptyForDir(t, dir)
		if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyManifestFiles after rebuilt latest cut: %v", err)
		}
	})

	// Codex #9 (P1-4): Pinned history reader survives complete-manifest replacement + duplicate-build failure cleanup.
	t.Run("pinned_history_reader_survives_complete_manifest_replacement_and_failed_cleanup", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x86)
		refsP := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "pin-p"))
		refsQ := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "pin-q"))
		if err := PublishManifest(dir, NewManifest(1, 1, refsP)); err != nil {
			t.Fatal(err)
		}
		var segP SegmentRef
		for _, r := range refsP {
			if r.Kind == SegmentHistory {
				segP = r
			}
		}

		// Pin manifest A containing P via PinHistoryReadView.
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		pinnedView, releaseView, err := mgr.PinHistoryReadView()
		if err != nil {
			t.Fatalf("PinHistoryReadView: %v", err)
		}
		defer releaseView()

		// Complete-manifest replacement installs B omitting P from BOTH Segments and Retired.
		mB := NewManifest(2, 2, refsQ)
		mB.Generation = 5
		if err := PublishManifest(dir, mB); err != nil {
			t.Fatal(err)
		}

		// Failing duplicate builder calls removeUnreferencedBuiltRoutingFile(dir, nil, segP):
		// tryHistoryRetirement MUST defer while pinnedView holds its read lease!
		removeUnreferencedBuiltRoutingFile(dir, nil, segP)
		if _, err := os.Stat(filepath.Join(dir, segP.Path)); err != nil {
			t.Fatalf("removeUnreferencedBuiltRoutingFile deleted %q out from under pinned reader: %v", segP.Path, err)
		}
		var rows []*rawdb.StateDomainChange
		if err := pinnedView.IterateStateDomainChanges(1, 1, func(c *rawdb.StateDomainChange) (bool, error) {
			rows = append(rows, c)
			return true, nil
		}); err != nil || len(rows) != 1 {
			t.Fatalf("pinned reader failed to read P after complete-manifest replacement + cleanup: rows=%d err=%v", len(rows), err)
		}
	})

	// Codex #10 (P2-3): First-time staging registration between compaction lookup and locked publish fails closed.
	t.Run("first_time_staging_registration_during_compaction_publish_rejected", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x87)
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "s1"))
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "s2"))
		if err := PublishManifest(dir, NewManifest(1, 2, append(append([]SegmentRef(nil), refs1...), refs2...))); err != nil {
			t.Fatal(err)
		}

		root := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		identity := rawdb.HistoryStagingIdentity{Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0x57}, NetworkID: 1, SourceID: [32]byte{16}, TargetID: [32]byte{17}}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(abs)) })

		// Directory starts UNBOUND; register first-time staging binding right between
		// compaction's pre-lock binding check and locked publication!
		var hookCalled atomic.Bool
		prevHook := testBeforeCompactionIntegrateHook
		testBeforeCompactionIntegrateHook = func(d string) {
			if d != dir {
				return
			}
			hookCalled.Store(true)
			if err := BindHistoryStagingColdRetention(d, staging); err != nil {
				t.Errorf("BindHistoryStagingColdRetention in compaction hook: %v", err)
			}
		}
		defer func() { testBeforeCompactionIntegrateHook = prevHook }()

		if _, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}); err == nil {
			t.Fatal("expected compaction to fail closed after concurrent first-time staging binding")
		}
		if !hookCalled.Load() {
			t.Fatal("expected testBeforeCompactionIntegrateHook to run")
		}
		live, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if live.Generation != 1 {
			t.Fatalf("manifest advanced to gen %d despite concurrent first-time staging binding", live.Generation)
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// Codex #11 (P2-4): Concurrent signed-catalog publication vs PrunePublishedSnapshotManifests.
	t.Run("concurrent_signed_catalog_publication_vs_published_manifest_expiration", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x88)
		refsA := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "cat-a"))
		refsB := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "cat-b"))
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x58}).Hex(), ForkConfigHash: checksumBytes([]byte("p2-4-cat"))}

		// Publish newer generation B first as the active signed catalog.
		mB := NewManifestForChain(2, 2, refsB, chain)
		mB.Generation = 10
		mB.PublishedUnix = time.Now().Unix()
		if err := PublishManifest(dir, mB); err != nil {
			t.Fatal(err)
		}
		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(B): %v", err)
		}

		// Restore older generation A (with old PublishedUnix outside grace) as root manifest.
		mA := NewManifestForChain(1, 1, refsA, chain)
		mA.Generation = 1
		mA.PublishedUnix = time.Now().Add(-48 * time.Hour).Unix()
		if err := PublishManifest(dir, mA); err != nil {
			t.Fatal(err)
		}

		// Right after PublishSignedSnapshotCatalog installs A's immutable manifest and
		// BEFORE writeSnapshotCatalog runs, launch PrunePublishedSnapshotManifests(dir, 1, 1ns).
		// Use deterministic lock-entry hooks (no sleep!) to prove expiration reached
		// manifestPublicationMu.Lock() and remained blocked until snapshot-catalog.json
		// pointed to A!
		pruneAtLock := make(chan struct{})
		pruneAcquiredLock := make(chan struct{})
		pruneDone := make(chan error, 1)
		var expectedManifestPath atomic.Value
		var pruneSawExpectedCatalog atomic.Bool
		var pruneRes *PrunePublishedSnapshotManifestsResult
		prevBeforePrune := testBeforePrunePublishedManifestsLockHook
		prevAfterPrune := testAfterPrunePublishedManifestsLockHook
		canonDir := canonicalSnapshotPath(dir)
		testBeforePrunePublishedManifestsLockHook = func(d string) {
			if canonicalSnapshotPath(d) == canonDir {
				close(pruneAtLock)
			}
		}
		testAfterPrunePublishedManifestsLockHook = func(d string) {
			if canonicalSnapshotPath(d) == canonDir {
				// Deterministic ordering proof: when PrunePublishedSnapshotManifests
				// finally enters its manifestPublicationMu critical section,
				// snapshot-catalog.json MUST ALREADY point to catA's immutable manifest!
				if wantPath, ok := expectedManifestPath.Load().(string); ok && wantPath != "" {
					if cat, err := LoadSnapshotCatalog(d); err == nil && cat != nil && cat.ManifestPath == wantPath {
						pruneSawExpectedCatalog.Store(true)
					}
				}
				close(pruneAcquiredLock)
			}
		}
		defer func() {
			testBeforePrunePublishedManifestsLockHook = prevBeforePrune
			testAfterPrunePublishedManifestsLockHook = prevAfterPrune
		}()

		prevHook := testAfterPublishImmutableManifestHook
		testAfterPublishImmutableManifestHook = func(d, manifestPath string) {
			if canonicalSnapshotPath(d) != canonDir {
				return
			}
			expectedManifestPath.Store(manifestPath)
			// Deterministic mutual-exclusion proof: PublishSignedSnapshotCatalog
			// MUST hold manifestPublicationMu right here (TryLock MUST fail!).
			if manifestPublicationMu.TryLock() {
				manifestPublicationMu.Unlock()
				t.Errorf("PublishSignedSnapshotCatalog did NOT hold manifestPublicationMu between immutable manifest install and catalog write")
			}
			go func() {
				var err error
				pruneRes, err = PrunePublishedSnapshotManifests(d, 1, time.Nanosecond)
				pruneDone <- err
			}()
			select {
			case <-pruneAtLock:
			case <-time.After(3 * time.Second):
				t.Errorf("PrunePublishedSnapshotManifests did not reach manifestPublicationMu.Lock()")
			}
			select {
			case <-pruneAcquiredLock:
				t.Errorf("PrunePublishedSnapshotManifests entered critical section while PublishSignedSnapshotCatalog held manifestPublicationMu")
			case <-time.After(15 * time.Millisecond):
			}
		}
		defer func() { testAfterPublishImmutableManifestHook = prevHook }()

		catA, err := PublishSignedSnapshotCatalog(dir, privKey)
		if err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(A): %v", err)
		}
		select {
		case <-pruneAcquiredLock:
		case <-time.After(3 * time.Second):
			t.Fatal("PrunePublishedSnapshotManifests never acquired manifestPublicationMu after publication released it")
		}
		if !pruneSawExpectedCatalog.Load() {
			t.Fatalf("PrunePublishedSnapshotManifests entered lock before snapshot-catalog.json pointed to %q", catA.ManifestPath)
		}
		select {
		case err := <-pruneDone:
			if err != nil {
				t.Fatalf("PrunePublishedSnapshotManifests: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for PrunePublishedSnapshotManifests completion")
		}
		if pruneRes == nil {
			t.Fatal("expected PrunePublishedSnapshotManifests result")
		}
		if _, err := os.Stat(filepath.Join(dir, catA.ManifestPath)); err != nil {
			t.Fatalf("PrunePublishedSnapshotManifests deleted freshly signed catalog manifest %q: %v", catA.ManifestPath, err)
		}
		if _, _, err := VerifySignedSnapshotCatalog(dir, chain, []ed25519.PublicKey{pubKey}); err != nil {
			t.Fatalf("VerifySignedSnapshotCatalog(A) failed after concurrent expiration: %v", err)
		}
	})

	// Codex #12 (P3-2 R5): Inject failure INSIDE the production streaming
	// builder AFTER original index temp file creation and BEFORE V7 rewrite
	// replacement, proving the production builder itself closes and deletes the
	// original staging temp file (zero manual test cleanup).
	t.Run("failed_v7_index_rewrite_cleans_up_original_temp_file", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x89)
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		if err := rawdb.WriteStateTxRange(db, 1, common.Hash{1}, 1, 1); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChange(db, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v7-tmp")); err != nil {
			t.Fatal(err)
		}
		cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		refTemplate := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        1,
			ToTxNum:          1,
			AggregationSteps: 1,
			Path:             stateDomainChangeHistorySegmentPath(1, 1),
		}
		errInjectedRewrite := errors.New("injected v7 index rewrite failure after temp creation")
		var seenOrigIndexTmp string
		prevRewriteHook := testBeforeHistoryIndexV7RewriteHook
		testBeforeHistoryIndexV7RewriteHook = func(_ context.Context, name string) error {
			if strings.HasPrefix(name, dir) {
				info, statErr := os.Stat(name)
				if statErr != nil || !info.Mode().IsRegular() || info.Size() == 0 {
					return fmt.Errorf("expected populated original index temp file at %q, statErr=%v", name, statErr)
				}
				seenOrigIndexTmp = name
				return errInjectedRewrite
			}
			return nil
		}
		defer func() { testBeforeHistoryIndexV7RewriteHook = prevRewriteHook }()

		t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
		if _, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContext(ctx, db, dir, refTemplate, cfg, etl.Options{}, nil); !errors.Is(err, errInjectedRewrite) {
			t.Fatalf("expected injected V7 rewrite error, got: %v", err)
		}
		if seenOrigIndexTmp == "" {
			t.Fatal("production streaming builder never reached rewriteStateDomainChangeBinaryIndexV7Context")
		}
		if _, err := os.Stat(seenOrigIndexTmp); !os.IsNotExist(err) {
			t.Fatalf("production builder leaked original index temp file %q after failed rewrite: stat err=%v", seenOrigIndexTmp, err)
		}
		entries, err := os.ReadDir(filepath.Join(dir, "history"))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if strings.Contains(entry.Name(), ".tmp") {
				t.Fatalf("unexpected temp file %q remained in history/ after failed V7 rewrite", entry.Name())
			}
		}
	})

	// Codex #13 (P2-5): Public CheckBalanceTraceSegment accepts valid checksum with ref.Size == 0.
	t.Run("public_CheckBalanceTraceSegment_accepts_zero_size_metadata", func(t *testing.T) {
		dir := t.TempDir()
		src := rawdb.NewMemoryChainDB()
		owner := balanceTraceTestAddress(0x8a)
		trace := balanceTraceTestBlockTrace(10, 1000)
		trace.TransactionBalanceTrace = []*contractpb.TransactionBalanceTrace{{
			Operation: []*contractpb.TransactionBalanceTrace_Operation{{
				Address: owner.Bytes(),
				Amount:  10,
			}},
		}}
		if err := rawdb.WriteBlockBalanceTrace(src, 10, trace); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteAccountTrace(src, owner.Bytes(), 10, 1000); err != nil {
			t.Fatal(err)
		}
		res, err := NewAggregator(dir).BuildBalanceTraces(src, 10, 10)
		if err != nil {
			t.Fatalf("BuildBalanceTraces: %v", err)
		}
		ref := res.Segments[0]
		ref.Size = 0 // unspecified size per public metadata contract
		if err := CheckBalanceTraceSegment(dir, ref); err != nil {
			t.Fatalf("public CheckBalanceTraceSegment rejected valid ref with Size=0: %v", err)
		}
		// Private pre-rename validation must still strictly enforce exact size.
		if err := checkBalanceTraceSegmentFile(filepath.Join(dir, ref.Path), ref, true); err == nil {
			t.Fatal("expected strict pre-rename validation to reject Size=0 mismatch")
		}
	})

	// Codex #14 (P1-5): Nested destination-directory sync failure blocks manifest publication.
	t.Run("nested_output_dir_sync_failure_blocks_manifest_publication", func(t *testing.T) {
		dir := t.TempDir()
		src := rawdb.NewMemoryChainDB()
		owner := balanceTraceTestAddress(0x8b)
		trace := balanceTraceTestBlockTrace(10, 1000)
		if err := rawdb.WriteBlockBalanceTrace(src, 10, trace); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteAccountTrace(src, owner.Bytes(), 10, 1000); err != nil {
			t.Fatal(err)
		}
		errNestedSync := errors.New("injected nested trace dir sync failure")
		var syncedTraceDir atomic.Bool
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if filepath.Base(syncTarget) == "trace" {
				syncedTraceDir.Store(true)
				return errNestedSync
			}
			return syncSnapshotDir(syncTarget)
		}
		defer func() { syncSnapshotOutputDirHook = prevSync }()

		if _, err := NewAggregator(dir).BuildBalanceTraces(src, 10, 10); !errors.Is(err, errNestedSync) {
			t.Fatalf("expected nested trace/ sync error to abort BuildBalanceTraces, got: %v", err)
		}
		if !syncedTraceDir.Load() {
			t.Fatal("expected syncSnapshotOutputDirHook to be called for nested trace/ dir")
		}
		if _, err := os.Stat(filepath.Join(dir, ManifestFile)); !os.IsNotExist(err) {
			t.Fatalf("manifest.json must NOT be published when nested output dir sync fails, got stat err=%v", err)
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// P3-3: historyStagingManifestIndexKey distinguishes same-generation/same-timestamp/same-count manifests.
	t.Run("historyStagingManifestIndexKey_distinguishes_same_gen_same_time_same_count", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x8c)
		refsA := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "idx-a"))
		refsB := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "idx-b"))

		const sharedUnix = int64(1700000000)
		mA := NewManifest(1, 1, refsA)
		mA.Generation = 7
		mA.PublishedUnix = sharedUnix
		mB := NewManifest(1, 1, refsB)
		mB.Generation = 7
		mB.PublishedUnix = sharedUnix

		idxA, err := historyStagingManifestTrioIndex(dir, mA)
		if err != nil {
			t.Fatalf("historyStagingManifestTrioIndex(A): %v", err)
		}
		idxB, err := historyStagingManifestTrioIndex(dir, mB)
		if err != nil {
			t.Fatalf("historyStagingManifestTrioIndex(B): %v", err)
		}
		if reflect.DeepEqual(idxA, idxB) {
			t.Fatal("historyStagingManifestTrioIndex reused stale cached trio index across distinct same-generation manifests")
		}
		// Isolated reset-epoch-only change (identical generation, timestamp, and active segments)
		// must also produce a distinct historyStagingManifestActiveDigest.
		mA2 := cloneManifest(mA)
		mA2.HistoryStagingResetEpoch = mA.HistoryStagingResetEpoch + 1
		if historyStagingManifestActiveDigest(mA) == historyStagingManifestActiveDigest(mA2) {
			t.Fatal("historyStagingManifestActiveDigest failed to distinguish isolated HistoryStagingResetEpoch change")
		}
	})
}

type failConditionalPutKVStore struct {
	ethdb.KeyValueStore
	shouldFail func(key []byte) error
}

func (s *failConditionalPutKVStore) Put(key, value []byte) error {
	if s.shouldFail != nil {
		if err := s.shouldFail(key); err != nil {
			return err
		}
	}
	return s.KeyValueStore.Put(key, value)
}

func TestStorage11_12_Round8_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// P1-1 & P3-2: MigrateHistoryV7 cleans up newly written outputs on any
	// definitive pre-rename failure (e.g. manifest CreateTemp failure on
	// read-only root dir after v8/ dir sync).
	t.Run("p1_1_p3_2_migration_pre_rename_failure_cleans_up_outputs", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("cannot enforce read-only directory permissions as root")
		}
		t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
		dir := t.TempDir()
		owner := coldBuilderOwner(0x91)
		refs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "mig-cleanup"))
		var idxRef SegmentRef
		for _, r := range refs {
			if r.Kind == SegmentInverted {
				idxRef = r
			}
		}
		// Replace .idx with unpaged V7 index so MigrateHistoryV7 must rewrite it.
		v7Bytes := buildUnpagedV7IndexBytesForSingleTx(t, ctx, dir, idxRef.Path)
		if err := os.WriteFile(filepath.Join(dir, idxRef.Path), v7Bytes, 0o644); err != nil {
			t.Fatal(err)
		}
		for i := range refs {
			if refs[i].Kind == SegmentInverted {
				refs[i].Size = uint64(len(v7Bytes))
				refs[i].Checksum = checksumBytes(v7Bytes)
			}
		}
		if err := PublishManifest(dir, NewManifest(1, 1, refs)); err != nil {
			t.Fatal(err)
		}

		// Right after nested v8/ dir sync succeeds during locked publication
		// precheck, make root dir read-only so os.CreateTemp for manifest.json
		// fails definitively BEFORE rename!
		var lockedRoot atomic.Bool
		var chmodErr error
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if err := syncSnapshotDir(syncTarget); err != nil {
				return err
			}
			// Count ONLY finalized non-temp trio outputs (.seg/.idx/.kv, excluding
			// dot-prefixed .tmp files) so root dir is locked only once the full
			// rewritten v8 trio is actually finalized and ready for manifest commit.
			if filepath.Base(syncTarget) == fmt.Sprintf("v%d", stateDomainChangeBinaryIndexCurrentVersion) && !lockedRoot.Load() {
				entries, _ := os.ReadDir(syncTarget)
				finalized := 0
				for _, e := range entries {
					name := e.Name()
					if strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp") {
						continue
					}
					finalized++
				}
				if finalized >= 3 {
					if lockedRoot.CompareAndSwap(false, true) {
						chmodErr = os.Chmod(dir, 0o555)
					}
				}
			}
			return nil
		}
		defer func() {
			syncSnapshotOutputDirHook = prevSync
			_ = os.Chmod(dir, 0o755)
		}()

		_, migErr := MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx})
		if restoreErr := os.Chmod(dir, 0o755); restoreErr != nil {
			t.Fatalf("restore root dir permissions: %v", restoreErr)
		}
		syncSnapshotOutputDirHook = prevSync
		if chmodErr != nil {
			t.Fatalf("chmod root dir 0o555: %v", chmodErr)
		}
		if migErr == nil {
			t.Fatal("expected MigrateHistoryV7 to fail when manifest CreateTemp hits read-only root dir")
		}
		if !errors.Is(migErr, os.ErrPermission) {
			t.Fatalf("expected permission error on manifest CreateTemp, got: %v", migErr)
		}
		if isManifestPostRenameSyncError(migErr) {
			t.Fatalf("expected definitive pre-rename error, got post-rename sync error: %v", migErr)
		}
		if !lockedRoot.Load() {
			t.Fatal("test did not trigger read-only root dir after v8/ trio creation")
		}
		// Wait: because chmod(0o555) was still active during MigrateHistoryV7's
		// cleanup, history/v8/ itself remained writable (0o755) so unlinking
		// files inside history/v8/ MUST have succeeded!
		vDir := filepath.Join(dir, "history", fmt.Sprintf("v%d", stateDomainChangeBinaryIndexCurrentVersion))
		entries, err := os.ReadDir(vDir)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			var names []string
			for _, e := range entries {
				names = append(names, e.Name())
			}
			t.Fatalf("MigrateHistoryV7 leaked rewritten outputs after pre-rename manifest CreateTemp failure: %v", names)
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// P1-2: Atomic immutable companion installation across streaming history,
	// legacy history, latest same-size .bt counterexample, competing pending
	// scope protection, and unreferenced orphan retry under activeBuild.
	t.Run("p1_2_immutable_companion_atomic_install_same_size_bt_legacy_and_orphan_retry", func(t *testing.T) {
		// (a) Competing pendingOutputScope protects companion even before manifest publication;
		// unreferenced differing orphan does NOT self-obstruct retry under activeBuild!
		dir := t.TempDir()
		rel := "history/test-comp.kv"
		bytesA := []byte("companion-bytes-A-v1")
		bytesB := []byte("companion-bytes-B-v2")
		scope1 := newPendingOutputScope(dir)
		scope2 := newPendingOutputScope(dir)
		defer scope1.Release()
		defer scope2.Release()

		tmpA := filepath.Join(dir, "tmpA")
		if err := os.WriteFile(tmpA, bytesA, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := publishStateDomainChangeBinaryFinalContext(
			withExistingPendingOutputScope(ctx, scope1),
			dir,
			SegmentRef{Path: rel},
			tmpA,
			uint64(len(bytesA)),
			checksumBytes(bytesA),
			false,
		); err != nil {
			t.Fatalf("Writer 1 install failed: %v", err)
		}
		// Writer 2 with different bytes MUST be rejected while scope1 pins rel!
		tmpB := filepath.Join(dir, "tmpB")
		if err := os.WriteFile(tmpB, bytesB, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := publishStateDomainChangeBinaryFinalContext(
			withExistingPendingOutputScope(ctx, scope2),
			dir,
			SegmentRef{Path: rel},
			tmpB,
			uint64(len(bytesB)),
			checksumBytes(bytesB),
			false,
		); err == nil {
			t.Fatal("Writer 2 overwrote companion pinned by competing pendingOutputScope")
		}
		got, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil || !bytes.Equal(got, bytesA) {
			t.Fatalf("Writer 1 companion mutated: got=%q err=%v", string(got), err)
		}

		// Now release scope1 so rel is an unreferenced orphan on disk.
		// Even while THIS builder holds activeBuild[dir] > 0, replacing the
		// unreferenced orphan MUST succeed (no activeBuild self-obstruction)!
		scope1.Release()
		endBuild := beginPendingSnapshotBuild(dir)
		defer endBuild()
		if err := os.WriteFile(tmpB, bytesB, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := publishStateDomainChangeBinaryFinalContext(
			withExistingPendingOutputScope(ctx, scope2),
			dir,
			SegmentRef{Path: rel},
			tmpB,
			uint64(len(bytesB)),
			checksumBytes(bytesB),
			false,
		); err != nil {
			t.Fatalf("activeBuild self-obstructed retry replacing unreferenced orphan: %v", err)
		}
		endBuild()
		got, err = os.ReadFile(filepath.Join(dir, rel))
		if err != nil || !bytes.Equal(got, bytesB) {
			t.Fatalf("expected unreferenced orphan to be replaced with bytesB, got=%q err=%v", string(got), err)
		}
		scope2.Release()

		// (b) Same-size latest .bt counterexample (block size 64 vs 128, P1-2.C):
		btDir := t.TempDir()
		acctKey := make([]byte, common.AccountIDLength)
		acctKey[len(acctKey)-1] = 0x9a
		entry := LatestEntry{Key: acctKey, Value: []byte("acct-val-1")}
		baseRef := SegmentRef{
			Dataset:   SegmentDatasetAccountLatest,
			Kind:      SegmentLatest,
			FromTxNum: 1,
			ToTxNum:   1,
			Path:      "latest/account-1-1.seg",
		}
		iterOne := func(yield func(LatestEntry) error) error { return yield(entry) }
		segRef, lidxRef, btRef, err := writeLatestBinarySegmentWithCompanionsContext(ctx, btDir, baseRef, iterOne, true)
		if err != nil {
			t.Fatalf("initial latest segment build: %v", err)
		}
		btAbs := filepath.Join(btDir, btRef.Path)
		btBytes, err := os.ReadFile(btAbs)
		if err != nil {
			t.Fatal(err)
		}
		// Craft valid block-size=64 .bt (exact SAME file size, 1 entry, different checksum!).
		bt64 := append([]byte(nil), btBytes...)
		binary.BigEndian.PutUint64(bt64[latestBinaryAccessorHeaderSize:latestBinaryBTreeHeaderSize], 64)
		if uint64(len(bt64)) != btRef.Size || bytes.Equal(bt64, btBytes) {
			t.Fatal("expected block-size 64 .bt to have identical size and distinct bytes")
		}
		if err := os.WriteFile(btAbs, bt64, 0o644); err != nil {
			t.Fatal(err)
		}
		btRef64 := btRef
		btRef64.Checksum = checksumBytes(bt64)
		if err := PublishManifest(btDir, NewManifest(1, 1, []SegmentRef{segRef, lidxRef, btRef64})); err != nil {
			t.Fatalf("PublishManifest(bt64): %v", err)
		}
		if _, err := VerifyManifestFiles(btDir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("VerifyManifestFiles(bt64) should be valid: %v", err)
		}
		// Rebuild identical payload (same .seg path) producing block-size=128 .bt at same .bt path:
		// MUST refuse to overwrite the live manifest's block-size=64 .bt!
		if _, _, _, err := writeLatestBinarySegmentWithCompanionsContext(ctx, btDir, baseRef, iterOne, true); err == nil {
			t.Fatal("expected writeLatestBinarySegmentWithCompanionsContext to refuse overwriting live same-size block-size-64 .bt")
		}
		afterBT, err := os.ReadFile(btAbs)
		if err != nil || !bytes.Equal(afterBT, bt64) {
			t.Fatalf("live block-size-64 .bt was overwritten: err=%v", err)
		}
		if _, err := VerifyManifestFiles(btDir, VerifyManifestOptions{Context: ctx, RequireChecksums: true}); err != nil {
			t.Fatalf("live manifest checksum broken after rejected latest rebuild: %v", err)
		}

		// (c) Legacy history writer (writeStateDomainChangeBinaryCompressedSegmentFiles)
		// refuses to overwrite a live-manifest-referenced companion with different bytes.
		legDir := t.TempDir()
		owner := coldBuilderOwner(0x92)
		ch := storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "legacy-guard")
		txRange := &rawdb.StateTxRange{BlockNum: 1, BlockHash: common.Hash{1}, BeginTxNum: 1, EndTxNum: 1}
		legTemplate := SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        1,
			ToTxNum:          1,
			AggregationSteps: 1,
			Path:             stateDomainChangeHistorySegmentPath(1, 1),
		}
		lSeg, lIdx, lAcc, err := writeStateDomainChangeBinaryCompressedSegmentFiles(legDir, legTemplate, []*rawdb.StateDomainChange{ch}, []*rawdb.StateTxRange{txRange})
		if err != nil {
			t.Fatalf("initial legacy write: %v", err)
		}
		// Mutate lIdx on disk + record mutated checksum in live manifest so legacy rewrite produces differing bytes at lIdx.Path.
		altIdx := []byte("live-manifest-distinct-idx-bytes")
		if err := os.WriteFile(filepath.Join(legDir, lIdx.Path), altIdx, 0o644); err != nil {
			t.Fatal(err)
		}
		lIdxAlt := lIdx
		lIdxAlt.Size = uint64(len(altIdx))
		lIdxAlt.Checksum = checksumBytes(altIdx)
		if err := PublishManifest(legDir, NewManifest(1, 1, []SegmentRef{lSeg, lIdxAlt, lAcc})); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := writeStateDomainChangeBinaryCompressedSegmentFiles(legDir, legTemplate, []*rawdb.StateDomainChange{ch}, []*rawdb.StateTxRange{txRange}); err == nil {
			t.Fatal("expected legacy compressed history writer to refuse overwriting live manifest companion")
		}
		if gotIdx, err := os.ReadFile(filepath.Join(legDir, lIdx.Path)); err != nil || !bytes.Equal(gotIdx, altIdx) {
			t.Fatalf("legacy history writer corrupted live manifest companion: err=%v", err)
		}
	})

	// P1-3: Remote fetch refuses conflicting protected destination before
	// modifying local generation A, AND enforces staging HistoryStagingResetEpoch.
	t.Run("p1_3_remote_fetch_conflicting_destination_and_staging_reset_epoch", func(t *testing.T) {
		t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x61}).Hex(), ForkConfigHash: checksumBytes([]byte("p1-3-fetch"))}
		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}

		// Build local generation A with segment P having bytesA.
		localDir := t.TempDir()
		owner := coldBuilderOwner(0x93)
		refsA := writeStorageRoutingTestSegment(t, localDir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "local-a"))
		var idxA SegmentRef
		for _, r := range refsA {
			if r.Kind == SegmentInverted {
				idxA = r
			}
		}
		mA := NewManifestForChain(1, 1, refsA, chain)
		mA.Generation = 1
		if err := PublishManifest(localDir, mA); err != nil {
			t.Fatal(err)
		}
		origIdxBytes, err := os.ReadFile(filepath.Join(localDir, idxA.Path))
		if err != nil {
			t.Fatal(err)
		}

		// Build remote signed catalog B referencing the SAME path idxA.Path with
		// valid DIFFERENT bytes (unpaged V7 index vs local paged V8 index)!
		remoteDir := t.TempDir()
		refsB := make([]SegmentRef, len(refsA))
		copy(refsB, refsA)
		for i, r := range refsB {
			srcBytes, err := os.ReadFile(filepath.Join(localDir, r.Path))
			if err != nil {
				t.Fatal(err)
			}
			if r.Path == idxA.Path {
				srcBytes = buildUnpagedV7IndexBytesForSingleTx(t, ctx, remoteDir, idxA.Path)
				refsB[i].Size = uint64(len(srcBytes))
				refsB[i].Checksum = checksumBytes(srcBytes)
			}
			dstAbs := filepath.Join(remoteDir, r.Path)
			if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(dstAbs, srcBytes, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		mB := NewManifestForChain(1, 1, refsB, chain)
		mB.Generation = 2
		if err := PublishManifest(remoteDir, mB); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(remoteDir, privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(remote B): %v", err)
		}
		srv := httptest.NewServer(http.FileServer(http.Dir(remoteDir)))
		defer srv.Close()

		// Fetch remote B into localDir: MUST fail refusing to overwrite idxA.Path!
		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			Dir:         localDir,
			BaseURL:     srv.URL,
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pubKey},
			HTTPClient:  srv.Client(),
		}); err == nil {
			t.Fatal("expected FetchRemoteSnapshot to refuse overwriting protected local companion with different bytes")
		}
		afterIdxBytes, err := os.ReadFile(filepath.Join(localDir, idxA.Path))
		if err != nil || !bytes.Equal(afterIdxBytes, origIdxBytes) {
			t.Fatalf("FetchRemoteSnapshot corrupted local generation A companion: err=%v", err)
		}
		if _, err := VerifyManifestFiles(localDir, VerifyManifestOptions{Context: ctx, ExpectedChain: &chain, RequireChecksums: true}); err != nil {
			t.Fatalf("local generation A broken after rejected remote fetch: %v", err)
		}

		// (b) Staging reset-epoch guard: active staging dir at epoch 2 MUST reject
		// remote catalog at epoch 1 and preserve staging readiness!
		epochDir := t.TempDir()
		refsEpoch2 := writeStorageRoutingTestSegment(t, epochDir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(2), "epoch2"))
		mEpoch2 := NewManifestForChain(1, 1, refsEpoch2, chain)
		mEpoch2.Generation = 3
		mEpoch2.HistoryStagingResetEpoch = 2
		if err := PublishManifest(epochDir, mEpoch2); err != nil {
			t.Fatal(err)
		}
		keyEpoch := historyStagingRetentionKey(epochDir)
		binding := &historyStagingRetentionBinding{ready: true}
		historyStagingRetention.Store(keyEpoch, binding)
		t.Cleanup(func() { historyStagingRetention.Delete(keyEpoch) })

		// Build clean non-conflicting remote catalog at HistoryStagingResetEpoch = 1.
		remoteEpoch1 := t.TempDir()
		refsEpoch1 := writeStorageRoutingTestSegment(t, remoteEpoch1, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(3), "epoch1"))
		mEpoch1 := NewManifestForChain(2, 2, refsEpoch1, chain)
		mEpoch1.Generation = 4
		mEpoch1.HistoryStagingResetEpoch = 1
		if err := PublishManifest(remoteEpoch1, mEpoch1); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(remoteEpoch1, privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(epoch1): %v", err)
		}
		srvEpoch1 := httptest.NewServer(http.FileServer(http.Dir(remoteEpoch1)))
		defer srvEpoch1.Close()

		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			Dir:         epochDir,
			BaseURL:     srvEpoch1.URL,
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pubKey},
			HTTPClient:  srvEpoch1.Client(),
		}); err == nil || !strings.Contains(err.Error(), "reset epoch") {
			t.Fatalf("expected FetchRemoteSnapshot to reject dropped staging reset epoch, got: %v", err)
		}
		if !binding.isReady() {
			t.Fatal("expected staging binding ready=true to remain intact after pre-rename reset-epoch rejection")
		}
		curManifest, err := LoadProductionManifest(epochDir)
		if err != nil || curManifest.HistoryStagingResetEpoch != 2 {
			t.Fatalf("expected epochDir manifest to remain at epoch 2, got m=%+v err=%v", curManifest, err)
		}
	})

	// P1-4: Concurrent resumable fetches for the same destination serialize
	// ownership so Fetch B (receiving HTTP 200) can NEVER open/truncate the
	// .part inode that Fetch A promoted to the final immutable path!
	t.Run("p1_4_concurrent_resumable_fetch_206_vs_200_no_truncation", func(t *testing.T) {
		dir := t.TempDir()
		payload := bytes.Repeat([]byte("resumable-segment-data-0123456789"), 64)
		ref := SegmentRef{
			Dataset:   SegmentDatasetEventLog,
			Kind:      SegmentEventLog,
			FromTxNum: 1,
			ToTxNum:   10,
			Path:      "event-logs/resumable-race.evlog",
			Size:      uint64(len(payload)),
			Checksum:  checksumBytes(payload),
		}
		abs := filepath.Join(dir, ref.Path)
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			t.Fatal(err)
		}
		// Seed a partial .part file containing the first half of payload.
		half := len(payload) / 2
		partPath := snapshotSegmentPartialPath(abs, ref.Checksum)
		if err := os.WriteFile(partPath, payload[:half], 0o644); err != nil {
			t.Fatal(err)
		}

		req1Entered := make(chan struct{})
		releaseReq1 := make(chan struct{})
		var releaseReq1Once sync.Once
		releaseReq1Fn := func() { releaseReq1Once.Do(func() { close(releaseReq1) }) }
		var reqCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := reqCount.Add(1)
			if n == 1 {
				close(req1Entered)
				<-releaseReq1
				// Serve 206 Partial Content for the remaining half!
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", half, len(payload)-1, len(payload)))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)-half))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[half:])
				return
			}
			// Any second request ignores Range and serves 200 OK (which would
			// trigger resetSnapshotSegmentPartial -> Truncate(0) if unserialized!).
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}))
		defer srv.Close()
		// Register handler release AFTER defer srv.Close() (LIFO) so any early
		// t.Fatal always unblocks the active handler BEFORE srv.Close() waits!
		defer releaseReq1Fn()

		type fetchRes struct {
			downloaded bool
			bytes      uint64
			err        error
		}
		resA := make(chan fetchRes, 1)
		resB := make(chan fetchRes, 1)
		scopeA := newPendingOutputScope(dir)
		scopeB := newPendingOutputScope(dir)
		defer scopeA.Release()
		defer scopeB.Release()
		scopeA.PinRefs(ref)
		scopeB.PinRefs(ref)

		// Install hook BEFORE starting either competing fetch worker, keyed on
		// canonicalSnapshotPath(abs) to match acquireSnapshotFetchDestLock!
		absKey := canonicalSnapshotPath(abs)
		fetchBAtLock := make(chan struct{})
		var destHookCalls atomic.Int32
		prevDestHook := testBeforeFetchDestLockWaitHook
		testBeforeFetchDestLockWaitHook = func(k string) {
			if k == absKey && destHookCalls.Add(1) == 2 {
				close(fetchBAtLock)
			}
		}
		defer func() { testBeforeFetchDestLockWaitHook = prevDestHook }()

		go func() {
			dl, n, err := fetchSnapshotSegmentWithScope(ctx, srv.Client(), srv.URL, dir, ref, scopeA)
			resA <- fetchRes{dl, n, err}
		}()
		select {
		case <-req1Entered:
		case <-time.After(3 * time.Second):
			t.Fatal("Fetch A did not reach HTTP server")
		}
		go func() {
			dl, n, err := fetchSnapshotSegmentWithScope(ctx, srv.Client(), srv.URL, dir, ref, scopeB)
			resB <- fetchRes{dl, n, err}
		}()
		select {
		case <-fetchBAtLock:
		case <-time.After(3 * time.Second):
			t.Fatal("Fetch B did not reach per-destination resumable lock")
		}
		// Deterministic contention check: verify snapshotFetchDestLocks holds refs==2
		// with semaphore full (Fetch A holding it, Fetch B queued as waiter #2).
		snapshotFetchDestLocks.mu.Lock()
		entry := snapshotFetchDestLocks.locks[absKey]
		var entryRefs, entrySemLen int
		if entry != nil {
			entryRefs = entry.refs
			entrySemLen = len(entry.sem)
		}
		snapshotFetchDestLocks.mu.Unlock()
		if entryRefs != 2 || entrySemLen != 1 {
			t.Fatalf("expected active destination-lock contention (refCount=2, semLen=1), got refCount=%d semLen=%d", entryRefs, entrySemLen)
		}
		if got := reqCount.Load(); got != 1 {
			t.Fatalf("Fetch B bypassed per-destination resumable lock: HTTP requests=%d, want 1", got)
		}
		releaseReq1Fn()
		var rA, rB fetchRes
		select {
		case rA = <-resA:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Fetch A completion")
		}
		select {
		case rB = <-resB:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Fetch B completion")
		}
		if rA.err != nil || !rA.downloaded {
			t.Fatalf("Fetch A failed: %+v", rA)
		}
		if rB.err != nil || rB.downloaded {
			t.Fatalf("expected Fetch B to reuse already-promoted file without re-downloading, got %+v", rB)
		}
		if got := reqCount.Load(); got != 1 {
			t.Fatalf("expected exactly 1 HTTP request total (Fetch B should reuse promoted file), got %d", got)
		}
		finalBytes, err := os.ReadFile(abs)
		if err != nil || !bytes.Equal(finalBytes, payload) {
			t.Fatalf("promoted segment bytes corrupted/truncated: len=%d want=%d err=%v", len(finalBytes), len(payload), err)
		}
	})

	// P1-5 & P2-4: Full published/ ancestor directory sync (including identical-bytes
	// reuse after failed sync), plus expiration root-dir sync before deletion and
	// published/manifests/ sync after deletion.
	t.Run("p1_5_p2_4_published_ancestry_sync_and_expiration_root_dir_sync", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0x94)
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x62}).Hex(), ForkConfigHash: checksumBytes([]byte("p1-5-sync"))}
		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "pub-1"))
		m1 := NewManifestForChain(1, 1, refs1, chain)
		m1.Generation = 1
		m1.PublishedUnix = time.Now().Add(-48 * time.Hour).Unix()
		if err := PublishManifest(dir, m1); err != nil {
			t.Fatal(err)
		}

		// (a) Fail ONLY the intermediate `<dir>/published` ancestor sync (while
		// `<dir>/published/manifests` succeeds!) -> PublishSignedSnapshotCatalog MUST fail!
		errPublishedAncestor := errors.New("injected intermediate published/ dir sync failure")
		publishedDir := canonicalSnapshotPath(filepath.Join(dir, "published"))
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == publishedDir {
				return errPublishedAncestor
			}
			return syncSnapshotDir(syncTarget)
		}
		defer func() { syncSnapshotOutputDirHook = prevSync }()

		if _, err := PublishSignedSnapshotCatalog(dir, privKey); !errors.Is(err, errPublishedAncestor) {
			t.Fatalf("expected intermediate published/ sync failure to abort catalog publish, got: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, SnapshotCatalogFile)); !os.IsNotExist(err) {
			t.Fatalf("snapshot-catalog.json must not exist after published/ ancestor sync failure, stat err=%v", err)
		}

		// (b) Retry while published/ STILL fails: immutable manifest already exists
		// with identical bytes, so reuse path MUST STILL re-sync published/ and fail!
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); !errors.Is(err, errPublishedAncestor) {
			t.Fatalf("identical-bytes reuse bypassed intermediate published/ ancestor sync: got %v", err)
		}

		// Clear fault -> now publish generation 1 and generation 2 cleanly.
		syncSnapshotOutputDirHook = prevSync
		cat1, err := PublishSignedSnapshotCatalog(dir, privKey)
		if err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(gen1) after clearing fault: %v", err)
		}
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "pub-2"))
		m2 := NewManifestForChain(2, 2, refs2, chain)
		m2.Generation = 2
		m2.PublishedUnix = time.Now().Unix()
		if err := PublishManifest(dir, m2); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(gen2): %v", err)
		}
		if _, _, err := VerifySignedSnapshotCatalog(dir, chain, []ed25519.PublicKey{pubKey}); err != nil {
			t.Fatalf("VerifySignedSnapshotCatalog(gen2): %v", err)
		}

		// (c) Expiration MUST sync root dir BEFORE trusting snapshot-catalog.json to delete gen 1!
		errRootSync := errors.New("injected catalog root dir sync failure")
		cleanRoot := filepath.Clean(dir)
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if filepath.Clean(syncTarget) == cleanRoot {
				return errRootSync
			}
			return syncSnapshotDir(syncTarget)
		}
		if _, err := PrunePublishedSnapshotManifests(dir, 1, time.Nanosecond); !errors.Is(err, errRootSync) {
			t.Fatalf("expected PrunePublishedSnapshotManifests to fail closed on root dir sync failure, got: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, cat1.ManifestPath)); err != nil {
			t.Fatalf("PrunePublishedSnapshotManifests deleted %q despite root dir sync failure: %v", cat1.ManifestPath, err)
		}

		// (d) Expiration MUST sync published/manifests AFTER deleting expired manifests!
		errManifestsSync := errors.New("injected published/manifests post-delete sync failure")
		manifestsDir := filepath.Clean(filepath.Join(dir, SnapshotPublishedDir))
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if filepath.Clean(syncTarget) == manifestsDir {
				return errManifestsSync
			}
			return syncSnapshotDir(syncTarget)
		}
		pruneRes, err := PrunePublishedSnapshotManifests(dir, 1, time.Nanosecond)
		if !errors.Is(err, errManifestsSync) || pruneRes == nil || pruneRes.Deleted != 1 {
			t.Fatalf("expected post-delete published/manifests sync error after deleting 1 manifest, got res=%+v err=%v", pruneRes, err)
		}
		syncSnapshotOutputDirHook = prevSync
	})

	// P2-3: Routing refresh callers reclaim failed built routing files AFTER
	// releasing their own shared historyReadLeaseGate.RLock (instead of
	// self-blocking tryHistoryRetirement), while still deferring for external
	// pinned readers.
	t.Run("p2_3_routing_refresh_reclaims_after_read_lease_release", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("cannot enforce read-only directory permissions as root")
		}
		dir := t.TempDir()
		owner := coldBuilderOwner(0x95)
		var allRefs []SegmentRef
		for i := uint64(1); i <= uint64(systemHistoryRoutingMaxNewSources); i++ {
			ch := &rawdb.StateDomainChange{
				TxNum:      i,
				BlockNum:   i,
				BlockHash:  common.Hash{byte(i)},
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractMetadata,
				Key:        []byte{byte(i)},
				PrevExists: true,
				Prev:       []byte("meta"),
			}
			refs := writeStorageRoutingTestSegment(t, dir, i, i, ch)
			allRefs = append(allRefs, refs...)
		}
		if err := PublishManifest(dir, NewManifest(1, uint64(systemHistoryRoutingMaxNewSources), allRefs)); err != nil {
			t.Fatal(err)
		}

		// Trigger metadata routing build where integration fails (read-only root dir
		// blocks manifest CreateTemp after .route is created in writable history/).
		// No external reader holds historyReadLeaseGate, so after refreshMetadata
		// releases its OWN RLock, deferredFailedOutputCleanup MUST remove the .route!
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(dir, 0o755) }()
		_, err := refreshMetadataHistoryRoutingContext(ctx, dir, false)
		_ = os.Chmod(dir, 0o755)
		if err == nil {
			t.Fatal("expected refreshMetadataHistoryRoutingContext to fail integrating into read-only root dir")
		}
		histEntries, err := os.ReadDir(filepath.Join(dir, "history"))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range histEntries {
			if strings.HasSuffix(e.Name(), ".route") {
				t.Fatalf("failed refreshMetadataHistoryRoutingContext leaked unreferenced routing file %q (self-blocked by own read lease!)", e.Name())
			}
		}

		// Now hold an EXTERNAL pinned reader via PinHistoryReadView: cleanup
		// MUST defer while the external reader is pinned! Reset the package
		// cursor for dir so the second pass rebuilds from tx 0.
		metadataRoutingRefreshCursor.Lock()
		metadataRoutingRefreshCursor.dir = ""
		metadataRoutingRefreshCursor.nextTx = 0
		metadataRoutingRefreshCursor.Unlock()

		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		_, releaseExternal, err := mgr.PinHistoryReadView()
		if err != nil {
			t.Fatal(err)
		}
		defer releaseExternal()
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		_, err = refreshMetadataHistoryRoutingContext(ctx, dir, false)
		_ = os.Chmod(dir, 0o755)
		if err == nil {
			t.Fatal("expected refreshMetadataHistoryRoutingContext with external pinned reader to fail on read-only root dir")
		}
		histEntries, err = os.ReadDir(filepath.Join(dir, "history"))
		if err != nil {
			t.Fatal(err)
		}
		foundRoute := false
		for _, e := range histEntries {
			if strings.HasSuffix(e.Name(), ".route") {
				foundRoute = true
				break
			}
		}
		if !foundRoute {
			t.Fatal("expected failed refresh cleanup to defer while external PinHistoryReadView reader is active")
		}
	})

	// P3-1: Aggregator.Build removes inner finalized .seg when companion
	// finalization fails (no outer beginPendingSnapshotBuild blocking inner cleanup).
	t.Run("p3_1_aggregator_build_cleans_up_inner_seg_on_companion_failure", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		owner := coldBuilderOwner(0x96)
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("agg-latest")); err != nil {
			t.Fatal(err)
		}
		hash := writeColdBuilderCanonicalBlock(t, db, 1)
		_ = seedTestMuHashHead(t, db, 1, 1, hash)
		if err := rawdb.WriteStateTxRange(db, 1, hash, 1, 1); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChange(db, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "agg-hist")); err != nil {
			t.Fatal(err)
		}

		errCompanionFail := errors.New("injected companion failure after .seg finalize")
		var seenSegPath string
		prevHook := testAfterHistorySegmentFinalizeHook
		testAfterHistorySegmentFinalizeHook = func(d string, historyRef SegmentRef) error {
			if d != dir {
				return nil
			}
			if _, statErr := os.Stat(filepath.Join(d, historyRef.Path)); statErr != nil {
				return fmt.Errorf("expected finalized .seg at %q inside hook: %w", historyRef.Path, statErr)
			}
			seenSegPath = historyRef.Path
			return errCompanionFail
		}
		defer func() { testAfterHistorySegmentFinalizeHook = prevHook }()

		_, err := NewAggregator(dir).Build(db, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 1})
		if !errors.Is(err, errCompanionFail) {
			t.Fatalf("expected injected companion failure from Aggregator.Build, got: %v", err)
		}
		if seenSegPath == "" {
			t.Fatal("Aggregator.Build never invoked streaming builder past .seg finalization")
		}
		if _, err := os.Stat(filepath.Join(dir, seenSegPath)); !os.IsNotExist(err) {
			t.Fatalf("Aggregator.Build stranded failed inner history .seg %q on disk: stat err=%v", seenSegPath, err)
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// P3-3 / P3-A: Panic during cache eviction setup across main cache entries AND
	// all three subordinate page mutexes (accPageMu, storPageMu, auxPageMu) rolls
	// back registry & per-cache retiringPaths without stranding ANY mutex!
	t.Run("p3_3_cache_eviction_setup_panic_rolls_back_retiring_state", func(t *testing.T) {
		for _, family := range []string{"accEntries", "accPageMu", "storPageMu", "auxPageMu"} {
			t.Run(family, func(t *testing.T) {
				stranded := false
				lockBounded := func(t *testing.T, mu *sync.Mutex, label string) {
					t.Helper()
					done := make(chan struct{})
					go func() {
						mu.Lock()
						close(done)
					}()
					select {
					case <-done:
					case <-time.After(2 * time.Second):
						stranded = true
						t.Fatalf("mutex %s remained stranded after recovered eviction panic", label)
					}
				}
				dir := t.TempDir()
				clean := normalizeImmutableReadCacheDir(dir)
				relPath := "history/panic-evict-" + family + ".route"

				cacheHealthy := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
				defer func() {
					if !stranded {
						cacheHealthy.Close()
					}
				}()
				cachePanicking := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
				defer func() {
					if !stranded {
						cachePanicking.Close()
					}
				}()

				// Seed an independent concurrent deletion B on the same relPath so we
				// prove panic rollback of deletion A does NOT clobber deletion B!
				finishConcurrentB := beginEvictImmutableReadCachesForPath(dir, relPath)
				defer func() {
					if !stranded {
						finishConcurrentB()
					}
				}()

				badShardKey := immutableAccountRoutingKey{path: relPath}
				badPageKey := immutableAccountPageKey{shard: badShardKey, index: 0}
				var cleanupMalformed func()
				switch family {
				case "accEntries":
					cachePanicking.mu.Lock()
					badElem := cachePanicking.accLRU.PushFront("not-a-cachedAccountRouting")
					cachePanicking.accEntries[badShardKey] = badElem
					cachePanicking.accByPath[relPath] = map[immutableAccountRoutingKey]struct{}{badShardKey: {}}
					cachePanicking.mu.Unlock()
					cleanupMalformed = func() {
						lockBounded(t, &cachePanicking.mu, "cachePanicking.mu")
						delete(cachePanicking.accEntries, badShardKey)
						delete(cachePanicking.accByPath, relPath)
						cachePanicking.accLRU.Remove(badElem)
						cachePanicking.mu.Unlock()
					}
				case "accPageMu":
					cachePanicking.accPageMu.Lock()
					badElem := cachePanicking.accDirPages.order.PushFront("not-a-page-entry")
					cachePanicking.accDirPages.items[badPageKey] = badElem
					cachePanicking.accPageMu.Unlock()
					cleanupMalformed = func() {
						lockBounded(t, &cachePanicking.accPageMu, "cachePanicking.accPageMu")
						cachePanicking.accDirPages.order.Remove(badElem)
						delete(cachePanicking.accDirPages.items, badPageKey)
						cachePanicking.accPageMu.Unlock()
					}
				case "storPageMu":
					cachePanicking.storPageMu.Lock()
					badElem := cachePanicking.storDirPages.order.PushFront("not-a-page-entry")
					cachePanicking.storDirPages.items[badPageKey] = badElem
					cachePanicking.storPageMu.Unlock()
					cleanupMalformed = func() {
						lockBounded(t, &cachePanicking.storPageMu, "cachePanicking.storPageMu")
						cachePanicking.storDirPages.order.Remove(badElem)
						delete(cachePanicking.storDirPages.items, badPageKey)
						cachePanicking.storPageMu.Unlock()
					}
				case "auxPageMu":
					cachePanicking.auxPageMu.Lock()
					badElem := cachePanicking.auxDirPages.order.PushFront("not-a-page-entry")
					cachePanicking.auxDirPages.items[badPageKey] = badElem
					cachePanicking.auxPageMu.Unlock()
					cleanupMalformed = func() {
						lockBounded(t, &cachePanicking.auxPageMu, "cachePanicking.auxPageMu")
						cachePanicking.auxDirPages.order.Remove(badElem)
						delete(cachePanicking.auxDirPages.items, badPageKey)
						cachePanicking.auxPageMu.Unlock()
					}
				}

				panicCh := make(chan any, 1)
				go func() {
					var rec any
					defer func() { panicCh <- rec }()
					defer func() { rec = recover() }()
					_ = beginEvictImmutableReadCachesForPath(dir, relPath)
				}()
				var recovered any
				select {
				case recovered = <-panicCh:
				case <-time.After(2 * time.Second):
					stranded = true
					t.Fatalf("[%s] beginEvictImmutableReadCachesForPath blocked during panic unwinding (likely stranded mutex)", family)
				}
				if recovered == nil {
					t.Fatalf("[%s] expected malformed cache entry to trigger panic inside beginEvictImmutableReadCachesForPath", family)
				}

				// Acquire EVERY relevant mutex with a hard timeout so any stranded
				// mutex fails cleanly instead of hanging the suite!
				cleanupMalformed()
				lockBounded(t, &cachePanicking.mu, "cachePanicking.mu")
				panickingRetiring := cachePanicking.retiringPaths[relPath]
				cachePanicking.mu.Unlock()
				lockBounded(t, &cachePanicking.accPageMu, "cachePanicking.accPageMu")
				cachePanicking.accPageMu.Unlock()
				lockBounded(t, &cachePanicking.storPageMu, "cachePanicking.storPageMu")
				cachePanicking.storPageMu.Unlock()
				lockBounded(t, &cachePanicking.auxPageMu, "cachePanicking.auxPageMu")
				cachePanicking.auxPageMu.Unlock()

				lockBounded(t, &cacheHealthy.mu, "cacheHealthy.mu")
				healthyRetiring := cacheHealthy.retiringPaths[relPath]
				cacheHealthy.mu.Unlock()

				lockBounded(t, &immutableReadCacheRegistry.mu, "immutableReadCacheRegistry.mu")
				regRetiring := immutableReadCacheRegistry.retiring[clean][relPath]
				immutableReadCacheRegistry.mu.Unlock()

				if regRetiring != 1 || healthyRetiring != 1 || panickingRetiring != 1 {
					t.Fatalf("[%s] unexpected retiring counts after panic rollback (want 1 from concurrent B): reg=%d healthy=%d panicking=%d",
						family, regRetiring, healthyRetiring, panickingRetiring)
				}

				finishConcurrentB()
				lockBounded(t, &immutableReadCacheRegistry.mu, "immutableReadCacheRegistry.mu")
				regAfter := immutableReadCacheRegistry.retiring[clean][relPath]
				immutableReadCacheRegistry.mu.Unlock()
				lockBounded(t, &cacheHealthy.mu, "cacheHealthy.mu")
				healthyAfter := cacheHealthy.retiringPaths[relPath]
				cacheHealthy.mu.Unlock()
				lockBounded(t, &cachePanicking.mu, "cachePanicking.mu")
				panickingAfter := cachePanicking.retiringPaths[relPath]
				cachePanicking.mu.Unlock()
				if regAfter != 0 || healthyAfter != 0 || panickingAfter != 0 {
					t.Fatalf("[%s] retiring state stranded after finishing B: reg=%d healthy=%d panicking=%d",
						family, regAfter, healthyAfter, panickingAfter)
				}
			})
		}
	})
}

func buildUnpagedV7IndexBytesForSingleTx(t *testing.T, ctx context.Context, dir, relPath string) []byte {
	t.Helper()
	v2Idx, v2IdxName, err := createStateDomainChangeBinaryTempFile(dir, relPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeStateDomainChangeBinaryHeaderTo(v2Idx, stateDomainChangeBinaryIndexMagic, 1, 1, 1); err != nil {
		_ = v2Idx.Close()
		_ = os.Remove(v2IdxName)
		t.Fatal(err)
	}
	var entry [stateDomainChangeBinaryIndexEntrySize]byte
	binary.BigEndian.PutUint64(entry[0:8], 1)
	binary.BigEndian.PutUint64(entry[8:16], stateDomainChangeBinaryTxRangeTableStart(stateDomainChangeBinaryVersionV6)+8+stateDomainChangeBinaryTxRangeSize)
	binary.BigEndian.PutUint64(entry[16:24], 0)
	binary.BigEndian.PutUint64(entry[24:32], 1)
	if _, err := v2Idx.Write(entry[:]); err != nil {
		_ = v2Idx.Close()
		_ = os.Remove(v2IdxName)
		t.Fatal(err)
	}
	v7File, v7Name, err := rewriteStateDomainChangeBinaryIndexV7UnpagedContext(ctx, v2Idx, v2IdxName)
	if err != nil {
		_ = v2Idx.Close()
		_ = os.Remove(v2IdxName)
		t.Fatal(err)
	}
	defer os.Remove(v7Name)
	if err := v7File.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(v7Name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestStorage11_12_Round9_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// P1-A: Aggregator.BuildLatestContext carries pendingOutputScope through
	// buildLatestSegmentsContext so concurrent same-size .bt substitution is
	// deterministically blocked BEFORE bulk PinRefs and BEFORE manifest commit.
	t.Run("p1_a_build_latest_context_concurrent_same_size_bt_protected", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xA1)
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("latest-p1a-payload")); err != nil {
			t.Fatal(err)
		}
		h1 := writeColdBuilderCanonicalBlock(t, db, 1)
		seedTestMuHashHead(t, db, 1, 10, h1)
		var btPath string
		var btBytes []byte
		var racedErr error
		var hitBT bool
		// Pause BuildLatestContext OUTSIDE manifestPublicationMu immediately after
		// account-latest completes (and BEFORE remaining domains, bulk PinRefs, or
		// manifest commit) and run the competing equal-size .bt installer to
		// completion synchronously right here.
		prevDomainHook := testAfterBuildLatestDomainHook
		testAfterBuildLatestDomainHook = func(d string, dataset SegmentDataset, refs []SegmentRef) {
			if canonicalSnapshotPath(d) != canonicalSnapshotPath(dir) || dataset != SegmentDatasetAccountLatest || hitBT {
				return
			}
			for _, ref := range refs {
				if strings.HasSuffix(ref.Path, ".bt") {
					btPath = ref.Path
					break
				}
			}
			if btPath == "" {
				return
			}
			hitBT = true
			raw, readErr := os.ReadFile(filepath.Join(dir, btPath))
			if readErr != nil {
				racedErr = fmt.Errorf("expected installed .bt %q before next domain: %w", btPath, readErr)
				return
			}
			btBytes = append([]byte(nil), raw...)
			tampered := append([]byte(nil), raw...)
			tampered[len(tampered)-1] ^= 0xff
			tmp := filepath.Join(dir, ".raced-bt.tmp")
			if writeErr := os.WriteFile(tmp, tampered, 0o644); writeErr != nil {
				racedErr = fmt.Errorf("write tampered .bt temp: %w", writeErr)
				return
			}
			defer os.Remove(tmp)
			_, racedErr = installImmutableSnapshotFile(dir, btPath, tmp, uint64(len(tampered)), checksumBytes(tampered), nil)
		}
		defer func() { testAfterBuildLatestDomainHook = prevDomainHook }()

		res, err := NewAggregator(dir).BuildLatestContext(ctx, db, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 10})
		testAfterBuildLatestDomainHook = prevDomainHook
		if err != nil {
			t.Fatalf("BuildLatestContext: %v", err)
		}
		if !hitBT || btPath == "" {
			t.Fatal("test hook did not observe account-latest .bt during BuildLatestContext")
		}
		if racedErr == nil || !strings.Contains(racedErr.Error(), "refusing to overwrite immutable snapshot file") {
			t.Fatalf("expected competing same-size .bt substitution to be rejected as protected immutable file BEFORE bulk PinRefs/commit, got: %v", racedErr)
		}
		gotFinal, err := os.ReadFile(filepath.Join(dir, btPath))
		if err != nil || !bytes.Equal(gotFinal, btBytes) {
			t.Fatalf("authentic .bt bytes corrupted after concurrent substitution attempt: err=%v", err)
		}
		if _, err := VerifyLoadedManifestFiles(dir, res.Manifest, VerifyManifestOptions{}); err != nil {
			t.Fatalf("VerifyLoadedManifestFiles after BuildLatestContext: %v", err)
		}
		assertPendingOutputsEmptyForDir(t, dir)
	})

	// P1-B: JSON latest/history writers and legacy binary multi-file writers
	// route through installImmutableSnapshotFile and preserve reuse vs create.
	t.Run("p1_b_json_and_legacy_binary_writers_atomic_install_and_cleanup", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xA2)

		// (a) JSON LatestSegment writer respects pendingOutputScope protection.
		relJSON := "latest/test-json-latest.json"
		jsonRef := SegmentRef{
			Dataset:   SegmentDatasetAccountLatest,
			Kind:      SegmentLatest,
			FromTxNum: 1,
			ToTxNum:   5,
			Path:      relJSON,
		}
		if _, err := WriteLatestSegment(dir, jsonRef, []LatestEntry{{Key: AccountSnapshotKey(owner), Value: []byte("val-A")}}); err != nil {
			t.Fatalf("WriteLatestSegment(A): %v", err)
		}
		pin := newPendingOutputScope(dir)
		pin.Pin(relJSON)
		if _, err := WriteLatestSegment(dir, jsonRef, []LatestEntry{{Key: AccountSnapshotKey(owner), Value: []byte("val-B")}}); err == nil {
			pin.Release()
			t.Fatal("expected WriteLatestSegment to refuse replacing pinned differing JSON file")
		}
		pin.Release()

		// (b) JSON StateDomainChangeSegment writer respects pendingOutputScope protection.
		relHistJSON := "history/test-json-hist.json"
		chA := []*rawdb.StateDomainChange{storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "json-A")}
		chB := []*rawdb.StateDomainChange{storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "json-B")}
		if _, err := WriteStateDomainChangeSegment(dir, SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: relHistJSON}, chA); err != nil {
			t.Fatalf("WriteStateDomainChangeSegment(A): %v", err)
		}
		pinH := newPendingOutputScope(dir)
		pinH.Pin(relHistJSON)
		if _, err := WriteStateDomainChangeSegment(dir, SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: relHistJSON}, chB); err == nil {
			pinH.Release()
			t.Fatal("expected WriteStateDomainChangeSegment to refuse replacing pinned differing JSON file")
		}
		pinH.Release()

		// (c) Legacy binary multi-file writer cleans up newly created .idx while
		// preserving pre-existing identical .seg when .kv fails dir sync.
		legDir := t.TempDir()
		refBase := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history/legacy-test-1-1.seg"}
		segRef, idxRef, accRef, err := writeStateDomainChangeBinaryFilesWithAccessor(legDir, refBase, chA)
		if err != nil {
			t.Fatalf("seed legacy binary trio: %v", err)
		}
		origSegBytes, err := os.ReadFile(filepath.Join(legDir, segRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		// Remove .idx and .kv while keeping pre-existing identical .seg on disk.
		if err := os.Remove(filepath.Join(legDir, idxRef.Path)); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(legDir, accRef.Path)); err != nil {
			t.Fatal(err)
		}
		errSyncFail := errors.New("injected legacy kv sync failure")
		var kvRenameSeen atomic.Bool
		prevRename := testBeforeImmutableCompanionRenameHook
		prevSync := syncSnapshotOutputDirHook
		testBeforeImmutableCompanionRenameHook = func(d, rel string) {
			if canonicalSnapshotPath(d) == canonicalSnapshotPath(legDir) && rel == accRef.Path {
				kvRenameSeen.Store(true)
			}
		}
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if kvRenameSeen.Load() && canonicalSnapshotPath(syncTarget) == canonicalSnapshotPath(filepath.Join(legDir, "history")) {
				return errSyncFail
			}
			return syncSnapshotDir(syncTarget)
		}
		defer func() {
			testBeforeImmutableCompanionRenameHook = prevRename
			syncSnapshotOutputDirHook = prevSync
		}()
		_, _, _, err = writeStateDomainChangeBinaryFilesWithAccessor(legDir, refBase, chA)
		testBeforeImmutableCompanionRenameHook = prevRename
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errSyncFail) {
			t.Fatalf("expected injected kv dir-sync error, got: %v", err)
		}
		// Pre-existing identical .seg MUST survive; newly created .idx and .kv MUST be reclaimed!
		gotSeg, err := os.ReadFile(filepath.Join(legDir, segRef.Path))
		if err != nil || !bytes.Equal(gotSeg, origSegBytes) {
			t.Fatalf("pre-existing identical .seg was damaged/deleted on companion failure: err=%v", err)
		}
		if _, err := os.Stat(filepath.Join(legDir, idxRef.Path)); !os.IsNotExist(err) {
			t.Fatalf("newly created .idx leaked after legacy companion failure: stat=%v", err)
		}
		if _, err := os.Stat(filepath.Join(legDir, accRef.Path)); !os.IsNotExist(err) {
			t.Fatalf("newly created .kv leaked after legacy companion failure: stat=%v", err)
		}
	})

	// P1-C: Differing-byte replacement blocked by active pinned history reader,
	// root dir sync failure, and missing-referenced file checksum/size mismatch.
	t.Run("p1_c_differing_replacement_reader_root_sync_and_missing_ref", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xA3)
		refs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "p1c"))
		if err := PublishManifest(dir, NewManifest(1, 1, refs)); err != nil {
			t.Fatal(err)
		}

		// (a) Active PinHistoryReadView blocks differing-byte replacement even
		// for an unreferenced file in dir; releasing the reader allows it.
		unrefRel := "history/unreferenced-p1c.seg"
		origBytes := []byte("unreferenced-bytes-A")
		replBytes := []byte("unreferenced-bytes-B")
		if err := os.WriteFile(filepath.Join(dir, unrefRel), origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		_, releaseView, err := (&Manager{dir: dir}).PinHistoryReadView()
		if err != nil {
			t.Fatalf("PinHistoryReadView: %v", err)
		}
		tmpB := filepath.Join(dir, ".tmp-repl-b")
		if err := os.WriteFile(tmpB, replBytes, 0o644); err != nil {
			releaseView()
			t.Fatal(err)
		}
		defer os.Remove(tmpB)
		if _, err := installImmutableSnapshotFile(dir, unrefRel, tmpB, uint64(len(replBytes)), checksumBytes(replBytes), nil); err == nil || !strings.Contains(err.Error(), "history read lease is active") {
			releaseView()
			t.Fatalf("expected differing replacement to fail while history reader is pinned, got: %v", err)
		}
		gotStillA, err := os.ReadFile(filepath.Join(dir, unrefRel))
		if err != nil || !bytes.Equal(gotStillA, origBytes) {
			releaseView()
			t.Fatalf("existing file mutated while history reader pinned: err=%v", err)
		}
		releaseView()

		// (b) Root dir sync failure blocks differing-byte replacement.
		errRootSync := errors.New("injected root sync failure")
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == canonicalSnapshotPath(dir) {
				return errRootSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = installImmutableSnapshotFile(dir, unrefRel, tmpB, uint64(len(replBytes)), checksumBytes(replBytes), nil)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errRootSync) {
			t.Fatalf("expected root sync error to block differing replacement, got: %v", err)
		}
		if got, _ := os.ReadFile(filepath.Join(dir, unrefRel)); !bytes.Equal(got, origBytes) {
			t.Fatal("existing file mutated despite root dir sync failure")
		}
		// With reader released and normal sync, unreferenced differing replacement succeeds!
		outcome, err := installImmutableSnapshotFile(dir, unrefRel, tmpB, uint64(len(replBytes)), checksumBytes(replBytes), nil)
		if err != nil || !outcome.Created || !outcome.SrcConsumed {
			t.Fatalf("expected unreferenced differing replacement to succeed when safe: outcome=%+v err=%v", outcome, err)
		}

		// (c) Missing referenced file rejects mismatched bytes and accepts exact bytes.
		var histRef SegmentRef
		for _, r := range refs {
			if r.Kind == SegmentHistory {
				histRef = r
				break
			}
		}
		histAbs := filepath.Join(dir, histRef.Path)
		authenticBytes, err := os.ReadFile(histAbs)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(histAbs); err != nil {
			t.Fatal(err)
		}
		wrongBytes := append([]byte(nil), authenticBytes...)
		wrongBytes[len(wrongBytes)-1] ^= 0x55
		tmpWrong := filepath.Join(dir, ".tmp-wrong")
		if err := os.WriteFile(tmpWrong, wrongBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmpWrong)
		if _, err := installImmutableSnapshotFile(dir, histRef.Path, tmpWrong, uint64(len(wrongBytes)), checksumBytes(wrongBytes), nil); err == nil || !strings.Contains(err.Error(), "refusing to install missing referenced file") {
			t.Fatalf("expected missing referenced file with mismatched bytes to fail, got: %v", err)
		}
		if _, statErr := os.Stat(histAbs); !os.IsNotExist(statErr) {
			t.Fatalf("mismatched bytes should not have been installed at missing referenced path: %v", statErr)
		}
		tmpRight := filepath.Join(dir, ".tmp-right")
		if err := os.WriteFile(tmpRight, authenticBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmpRight)
		if outcome, err := installImmutableSnapshotFile(dir, histRef.Path, tmpRight, histRef.Size, histRef.Checksum, nil); err != nil || !outcome.Created {
			t.Fatalf("expected exact matching bytes to restore missing referenced file: outcome=%+v err=%v", outcome, err)
		}
	})

	// P1-D & P1-E: Real HistoryStagingManager with certified cold binding:
	// rejects displaced bound trios, generation regression, and partial profiles;
	// succeeds & rebinds on compatible lineage manifest carrying bound trios in Retired.
	t.Run("p1_d_p1_e_remote_fetch_real_staging_compatibility_and_partial_profile", func(t *testing.T) {
		dir := t.TempDir()
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{1}).Hex()}
		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}

		// Build 2 contiguous 512-block history trios covering bucket 1 [1024, 2047].
		blocks := make([]rawdb.HistoryStagingBlockProof, rawdb.StateHistoryChunkBucketBlocks)
		ranges := make([]*rawdb.StateTxRange, len(blocks))
		for i := range blocks {
			n := uint64(1024 + i)
			hash := common.Hash{byte(n >> 8), byte(n)}
			blocks[i] = rawdb.HistoryStagingBlockProof{Number: n, Hash: hash, BeginTxNum: n, EndTxNum: n}
			ranges[i] = &rawdb.StateTxRange{BlockNum: n, BlockHash: hash, BeginTxNum: n, EndTxNum: n}
		}
		changes := []*rawdb.StateDomainChange{
			binaryStateDomainChange(blocks[5].Number, blocks[5].BeginTxNum, 1, "early"),
			binaryStateDomainChange(blocks[600].Number, blocks[600].BeginTxNum, 1, "late"),
		}
		for _, ch := range changes {
			ch.BlockHash = blocks[int(ch.BlockNum-1024)].Hash
		}
		writeLeafIn := func(targetDir string, start, end int, rows []*rawdb.StateDomainChange) []SegmentRef {
			t.Helper()
			ref := SegmentRef{
				Dataset:   SegmentDatasetStateDomainChange,
				Kind:      SegmentHistory,
				FromTxNum: blocks[start].BeginTxNum,
				ToTxNum:   blocks[end-1].EndTxNum,
				Path:      stateDomainChangeHistorySegmentPath(blocks[start].BeginTxNum, blocks[end-1].EndTxNum),
			}
			h, idx, acc, err := writeHistorySegmentFiles(targetDir, ref, rows, ranges[start:end])
			if err != nil {
				t.Fatal(err)
			}
			return []SegmentRef{h, idx, acc}
		}
		localLeaf1 := writeLeafIn(dir, 0, 512, changes[:1])
		localLeaf2 := writeLeafIn(dir, 512, 1024, changes[1:])
		localRefs := append(append([]SegmentRef(nil), localLeaf1...), localLeaf2...)
		localManifest := NewManifestForChain(1024, 2047, localRefs, chain)
		localManifest.Generation = 4
		if err := PublishManifest(dir, localManifest); err != nil {
			t.Fatal(err)
		}

		// Initialize REAL HistoryStagingManager + certify cold binding on bucket 1
		// with ManifestEpoch=4 == localManifest.Generation=4 so initial startup
		// cold-binding verification succeeds cleanly.
		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		identity := rawdb.HistoryStagingIdentity{
			Version:     rawdb.HistoryStagingFormatVersion,
			GenesisHash: common.Hash{1},
			NetworkID:   1,
			SourceID:    [32]byte{2},
			TargetID:    [32]byte{3},
		}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := staging.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
			t.Fatal(err)
		}
		for _, row := range ranges {
			if err := rawdb.WriteStateTxRange(hot, row.BlockNum, row.BlockHash, row.BeginTxNum, row.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		needed := make([]bool, len(blocks))
		for i := range needed {
			needed[i] = true
		}
		spans, err := BuildHistoryStagingColdSpans(ctx, dir, localManifest, blocks, needed)
		if err != nil || len(spans) != 2 {
			t.Fatalf("BuildHistoryStagingColdSpans: len=%d err=%v", len(spans), err)
		}
		coldBinding := rawdb.HistoryStagingColdBinding{
			Version:       rawdb.HistoryStagingFormatVersion,
			Bucket:        1,
			Epoch:         1,
			BindingEpoch:  1,
			ManifestEpoch: 4,
			Spans:         spans,
		}
		if err := staging.CertifyColdRange(ctx, coldBinding, func() error {
			return VerifyHistoryStagingColdBinding(ctx, dir, localManifest, coldBinding, blocks)
		}); err != nil {
			t.Fatalf("CertifyColdRange: %v", err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatalf("BindHistoryStagingColdRetention: %v", err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// Build merged [1024, 2047] trio in a remote staging source directory.
		remoteDisplaced := t.TempDir()
		mergedRefs := writeLeafIn(remoteDisplaced, 0, 1024, changes)

		// (a) Displaced bound trios omitted from remote manifest (neither active nor Retired) -> REJECT!
		mDisplaced := NewManifestForChain(1024, 2047, mergedRefs, chain)
		mDisplaced.Generation = 5
		if err := PublishManifest(remoteDisplaced, mDisplaced); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(remoteDisplaced, privKey); err != nil {
			t.Fatal(err)
		}
		srvDisplaced := httptest.NewServer(http.FileServer(http.Dir(remoteDisplaced)))
		defer srvDisplaced.Close()
		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			BaseURL:     srvDisplaced.URL,
			Dir:         dir,
			HTTPClient:  srvDisplaced.Client(),
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pubKey},
		}); err == nil || !strings.Contains(err.Error(), "staging") {
			t.Fatalf("expected displaced remote manifest omitting bound trios to be rejected, got: %v", err)
		}
		curAfterDisplaced, err := LoadProductionManifest(dir)
		if err != nil || curAfterDisplaced.Generation != localManifest.Generation {
			t.Fatalf("displaced remote fetch modified local manifest: gen=%d want=%d err=%v", curAfterDisplaced.Generation, localManifest.Generation, err)
		}

		// (b1) Generation regression below local prior.Generation (3 < 4) -> REJECT!
		remoteLowGen := t.TempDir()
		lowRefs := append(writeLeafIn(remoteLowGen, 0, 512, changes[:1]), writeLeafIn(remoteLowGen, 512, 1024, changes[1:])...)
		mLowGen := NewManifestForChain(1024, 2047, lowRefs, chain)
		mLowGen.Generation = 3
		if err := PublishManifest(remoteLowGen, mLowGen); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(remoteLowGen, privKey); err != nil {
			t.Fatal(err)
		}
		srvLowGen := httptest.NewServer(http.FileServer(http.Dir(remoteLowGen)))
		defer srvLowGen.Close()
		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			BaseURL:     srvLowGen.URL,
			Dir:         dir,
			HTTPClient:  srvLowGen.Client(),
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pubKey},
		}); err == nil || !strings.Contains(err.Error(), "regresses below local staged generation 4") {
			t.Fatalf("expected remote manifest generation 3 < local prior generation 4 to be rejected by prior-generation check, got: %v", err)
		}

		// (b2) Independent coldBinding.ManifestEpoch check (2 < 3 < 4): simulate an
		// offline lower-generation (2) manifest on disk while coldBinding.ManifestEpoch=4
		// -> incoming generation 3 > local 2 MUST STILL be rejected by ManifestEpoch 4!
		localGen2 := cloneManifest(localManifest)
		localGen2.Generation = 2
		gen2Bytes, err := marshalManifestJSON(localGen2)
		if err != nil {
			t.Fatal(err)
		}
		gen4Bytes, err := marshalManifestJSON(localManifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := writeManifestBytes(dir, gen2Bytes); err != nil {
			t.Fatal(err)
		}
		loadedManifestCache.clear()
		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			BaseURL:     srvLowGen.URL,
			Dir:         dir,
			HTTPClient:  srvLowGen.Client(),
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pubKey},
		}); err == nil || !strings.Contains(err.Error(), "cold binding manifest epoch") {
			t.Fatalf("expected remote manifest generation 3 < coldBinding.ManifestEpoch 4 (with local gen 2) to be rejected by manifest epoch check, got: %v", err)
		}
		// Restore valid Generation=4 local manifest before sub-cases (c) & (d).
		if err := writeManifestBytes(dir, gen4Bytes); err != nil {
			t.Fatal(err)
		}
		loadedManifestCache.clear()

		// (c) Partial profile (FetchProfileLatest) on staging-bound dir -> REJECT!
		remotePartial := t.TempDir()
		partialHist := append(writeLeafIn(remotePartial, 0, 512, changes[:1]), writeLeafIn(remotePartial, 512, 1024, changes[1:])...)
		latestDB := rawdb.NewMemoryDatabase()
		defer latestDB.Close()
		if err := rawdb.WriteStateAccountLatest(latestDB, coldBuilderOwner(0xA4), []byte("p1e-latest")); err != nil {
			t.Fatal(err)
		}
		hLatest := writeColdBuilderCanonicalBlock(t, latestDB, 1)
		seedTestMuHashHead(t, latestDB, 1, 2047, hLatest)
		latestRes, err := NewAggregator(remotePartial).BuildLatestContext(ctx, latestDB, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 2047})
		if err != nil {
			t.Fatal(err)
		}
		mPartial := NewManifestForChain(1024, 2047, append(partialHist, latestRes.Segments...), chain)
		mPartial.Generation = 6
		if err := PublishManifest(remotePartial, mPartial); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(remotePartial, privKey); err != nil {
			t.Fatal(err)
		}
		srvPartial := httptest.NewServer(http.FileServer(http.Dir(remotePartial)))
		defer srvPartial.Close()
		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			BaseURL:     srvPartial.URL,
			Dir:         dir,
			HTTPClient:  srvPartial.Client(),
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pubKey},
			Profile:     FetchProfileLatest,
		}); err == nil || !strings.Contains(err.Error(), "partial fetch profile") {
			t.Fatalf("expected partial profile on staging-bound dir to be rejected, got: %v", err)
		}

		// (d) Compatible lineage remote manifest carrying merged [1024, 2047] in Segments
		// AND the bound leaf trios in Retired -> SUCCEEDS & rebinds cold binding!
		remoteCompat := t.TempDir()
		compatMerged := writeLeafIn(remoteCompat, 0, 1024, changes)
		mCompat := NewManifestForChain(1024, 2047, compatMerged, chain)
		mCompat.Generation = 7
		mCompat.Retired = append([]SegmentRef(nil), localRefs...)
		if err := PublishManifest(remoteCompat, mCompat); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(remoteCompat, privKey); err != nil {
			t.Fatal(err)
		}
		srvCompat := httptest.NewServer(http.FileServer(http.Dir(remoteCompat)))
		defer srvCompat.Close()
		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			BaseURL:     srvCompat.URL,
			Dir:         dir,
			HTTPClient:  srvCompat.Client(),
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pubKey},
		}); err != nil {
			t.Fatalf("expected compatible lineage remote manifest to succeed & rebind, got: %v", err)
		}
		fetchedManifest, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatalf("LoadProductionManifest after compatible fetch: %v", err)
		}
		if fetchedManifest.Generation != 7 {
			t.Fatalf("expected fetched manifest generation 7, got %d", fetchedManifest.Generation)
		}
		route, ok, err := staging.ReadRoute(1)
		if err != nil || !ok {
			t.Fatalf("ReadRoute(1) after compatible fetch: ok=%v err=%v", ok, err)
		}
		rebound, ok, err := staging.ReadColdBindingAt(route.Epoch, route.Bucket)
		if err != nil || !ok {
			t.Fatalf("ReadColdBindingAt after compatible fetch: ok=%v err=%v", ok, err)
		}
		_, mergedIDs, err := historyStagingTriosFromSlice(compatMerged)
		if err != nil || len(mergedIDs) != 1 {
			t.Fatalf("merged trios: len=%d err=%v", len(mergedIDs), err)
		}
		mergedContentID := mergedIDs[0]
		if rebound.ManifestEpoch != 7 || len(rebound.Spans) == 0 {
			t.Fatalf("expected rebound cold binding at ManifestEpoch=7 with non-empty spans, got epoch=%d spans=%d", rebound.ManifestEpoch, len(rebound.Spans))
		}
		for i, sp := range rebound.Spans {
			if sp.ContentID != mergedContentID {
				t.Fatalf("rebound span[%d] ContentID=%x does not point to new merged trio %x", i, sp.ContentID, mergedContentID)
			}
		}
		if err := VerifyHistoryStagingColdBinding(ctx, dir, fetchedManifest, rebound, blocks); err != nil {
			t.Fatalf("VerifyHistoryStagingColdBinding after compatible fetch: %v", err)
		}
	})

	// P1-F: Symlink-aliased directory paths share fetch destination locks,
	// pending output scopes, and staging retention bindings, plus ctx-cancel wait.
	t.Run("p1_f_symlink_alias_coordination_and_fetch_cancel", func(t *testing.T) {
		root := t.TempDir()
		realDir := filepath.Join(root, "real")
		aliasDir := filepath.Join(root, "alias")
		if err := os.MkdirAll(filepath.Join(realDir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realDir, aliasDir); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		if canonicalSnapshotPath(realDir) != canonicalSnapshotPath(aliasDir) {
			t.Fatalf("canonicalSnapshotPath mismatch: real=%q alias=%q", canonicalSnapshotPath(realDir), canonicalSnapshotPath(aliasDir))
		}

		// (a) Pending output scope pinned via realDir blocks differing install via aliasDir.
		pinRel := "history/symlink-pin.seg"
		if err := os.WriteFile(filepath.Join(realDir, pinRel), []byte("pin-A"), 0o644); err != nil {
			t.Fatal(err)
		}
		scopeReal := newPendingOutputScope(realDir)
		scopeReal.Pin(pinRel)
		tmpAlias := filepath.Join(aliasDir, ".tmp-alias")
		if err := os.WriteFile(tmpAlias, []byte("pin-B"), 0o644); err != nil {
			scopeReal.Release()
			t.Fatal(err)
		}
		defer os.Remove(tmpAlias)
		if _, err := installImmutableSnapshotFile(aliasDir, pinRel, tmpAlias, 5, checksumBytes([]byte("pin-B")), nil); err == nil {
			scopeReal.Release()
			t.Fatal("expected pending output pinned on realDir to block differing install via aliasDir")
		}
		scopeReal.Release()

		// (b) Staging retention registered on realDir is visible via aliasDir.
		keyReal := historyStagingRetentionKey(realDir)
		historyStagingRetention.Store(keyReal, &historyStagingRetentionBinding{ready: true})
		t.Cleanup(func() { historyStagingRetention.Delete(keyReal) })
		if !historyStagingColdRetentionActive(aliasDir) {
			t.Fatal("expected historyStagingColdRetentionActive(aliasDir) == true when bound on realDir")
		}

		// (c) Concurrent resumable fetch on realDir vs aliasDir shares ONE dest lock,
		// supports ctx-cancellation while waiting, and avoids duplicate HTTP downloads.
		payload := bytes.Repeat([]byte("SYMLINK-FETCH-DATA-"), 256)
		half := len(payload) / 2
		ref := SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: 1,
			ToTxNum:   1,
			Path:      "history/symlink-resumable.seg",
			Size:      uint64(len(payload)),
			Checksum:  checksumBytes(payload),
		}
		realAbs := filepath.Join(realDir, ref.Path)
		if err := os.WriteFile(snapshotSegmentPartialPath(realAbs, ref.Checksum), payload[:half], 0o644); err != nil {
			t.Fatal(err)
		}

		req1Entered := make(chan struct{})
		releaseReq1 := make(chan struct{})
		var releaseOnce sync.Once
		releaseReq1Fn := func() { releaseOnce.Do(func() { close(releaseReq1) }) }
		var reqCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if reqCount.Add(1) == 1 {
				close(req1Entered)
				<-releaseReq1
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", half, len(payload)-1, len(payload)))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)-half))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[half:])
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}))
		defer srv.Close()
		defer releaseReq1Fn()

		canonKey := canonicalSnapshotPath(realAbs)
		waiters := make(chan struct{}, 4)
		prevHook := testBeforeFetchDestLockWaitHook
		testBeforeFetchDestLockWaitHook = func(k string) {
			if k == canonKey {
				waiters <- struct{}{}
			}
		}
		defer func() { testBeforeFetchDestLockWaitHook = prevHook }()

		type fetchRes struct {
			dl  bool
			err error
		}
		resA := make(chan fetchRes, 1)
		resCancel := make(chan fetchRes, 1)
		resAlias := make(chan fetchRes, 1)

		go func() {
			dl, _, err := fetchSnapshotSegmentWithScope(ctx, srv.Client(), srv.URL, realDir, ref, nil)
			resA <- fetchRes{dl, err}
		}()
		select {
		case <-req1Entered:
		case <-time.After(3 * time.Second):
			t.Fatal("Fetch A did not reach HTTP server")
		}
		select {
		case <-waiters:
		case <-time.After(3 * time.Second):
			t.Fatal("Fetch A did not report entering dest lock")
		}

		// Launch cancellable Fetch B via aliasDir and cancel while blocked on dest lock!
		cancelCtx, cancelB := context.WithCancel(ctx)
		go func() {
			dl, _, err := fetchSnapshotSegmentWithScope(cancelCtx, srv.Client(), srv.URL, aliasDir, ref, nil)
			resCancel <- fetchRes{dl, err}
		}()
		select {
		case <-waiters:
		case <-time.After(3 * time.Second):
			cancelB()
			t.Fatal("cancellable Fetch B on aliasDir did not reach shared canonical dest lock")
		}
		cancelB()
		select {
		case r := <-resCancel:
			if !errors.Is(r.err, context.Canceled) {
				t.Fatalf("expected cancelled Fetch B to return context.Canceled, got: %+v", r)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("cancelled Fetch B did not unblock from dest lock")
		}

		// Launch Fetch C via aliasDir -> waits on same lock, then reuses promoted file!
		go func() {
			dl, _, err := fetchSnapshotSegmentWithScope(ctx, srv.Client(), srv.URL, aliasDir, ref, nil)
			resAlias <- fetchRes{dl, err}
		}()
		select {
		case <-waiters:
		case <-time.After(3 * time.Second):
			t.Fatal("Fetch C on aliasDir did not reach shared canonical dest lock")
		}
		releaseReq1Fn()
		select {
		case rA := <-resA:
			if rA.err != nil || !rA.dl {
				t.Fatalf("Fetch A failed: %+v", rA)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Fetch A")
		}
		select {
		case rC := <-resAlias:
			if rC.err != nil || rC.dl {
				t.Fatalf("expected Fetch C via aliasDir to reuse promoted file without re-download, got: %+v", rC)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Fetch C")
		}
		if got := reqCount.Load(); got != 1 {
			t.Fatalf("expected 1 total HTTP request across realDir+aliasDir, got %d", got)
		}
	})

	// P1-G: Root "." directory sync works (is NOT skipped), zero-delete retry
	// of PrunePublishedSnapshotManifests still enforces published/manifests sync,
	// and PruneRetired refuses reclamation when published/manifests sync fails.
	t.Run("p1_g_root_dot_sync_and_published_manifest_retry_sync", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xA5)
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{9}).Hex()}
		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		_ = pubKey
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "dot-1"))
		if err := PublishManifest(dir, NewManifestForChain(1, 1, refs1, chain)); err != nil {
			t.Fatal(err)
		}

		// (a) Relative root "." MUST be synced during PublishSignedSnapshotCatalog & PrunePublishedSnapshotManifests!
		m1 := NewManifestForChain(1, 1, refs1, chain)
		m1.PublishedUnix = time.Now().Add(-2 * time.Hour).Unix()
		if err := PublishManifest(dir, m1); err != nil {
			t.Fatal(err)
		}

		t.Chdir(dir)
		rootCanon := canonicalSnapshotPath(dir)
		pubDirCanon := canonicalSnapshotPath(filepath.Join(dir, "published", "manifests"))
		var syncMu sync.Mutex
		var syncOrder []string
		var rootSyncCatalogPaths []string
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			syncMu.Lock()
			switch canonicalSnapshotPath(syncTarget) {
			case rootCanon:
				if filepath.Clean(syncTarget) == "." {
					syncOrder = append(syncOrder, "root-dot")
				} else {
					syncOrder = append(syncOrder, "root-canon")
				}
				if cat, loadErr := LoadSnapshotCatalog(dir); loadErr == nil && cat != nil && cat.ManifestPath != "" {
					syncOrder = append(syncOrder, "root-after-catalog-rename:"+cat.ManifestPath)
					rootSyncCatalogPaths = append(rootSyncCatalogPaths, cat.ManifestPath)
				}
			case pubDirCanon:
				syncOrder = append(syncOrder, "pub-manifests")
			}
			syncMu.Unlock()
			return syncSnapshotDir(syncTarget)
		}
		defer func() { syncSnapshotOutputDirHook = prevSync }()

		cat1, err := PublishSignedSnapshotCatalog(".", privKey)
		if err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(.): %v", err)
		}
		syncMu.Lock()
		cat1Events := append([]string(nil), syncOrder...)
		cat1RootPaths := append([]string(nil), rootSyncCatalogPaths...)
		syncOrder = nil
		rootSyncCatalogPaths = nil
		syncMu.Unlock()
		sawPubIdx, sawCatalogRootIdx := -1, -1
		wantAfterRenameEvent := "root-after-catalog-rename:" + cat1.ManifestPath
		for idx, ev := range cat1Events {
			if ev == "pub-manifests" && sawPubIdx < 0 {
				sawPubIdx = idx
			}
			if ev == wantAfterRenameEvent && sawPubIdx >= 0 {
				sawCatalogRootIdx = idx
			}
		}
		if sawPubIdx < 0 || sawCatalogRootIdx <= sawPubIdx {
			t.Fatalf("PublishSignedSnapshotCatalog('.') did not sync root AFTER snapshot-catalog.json pointed to %q (events=%v, rootCatalogPaths=%v)",
				cat1.ManifestPath, cat1Events, cat1RootPaths)
		}

		// Publish catalog 2 so catalog 1 (PublishedUnix = -2h) deterministically expires,
		// and fail published/manifests sync AFTER unlink on attempt 1!
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "dot-2"))
		m2 := NewManifestForChain(1, 2, refs2, chain)
		m2.Generation = 2
		m2.Retired = append([]SegmentRef(nil), refs1...)
		if err := PublishManifest(".", m2); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(".", privKey); err != nil {
			t.Fatalf("PublishSignedSnapshotCatalog(2): %v", err)
		}

		errPubSync := errors.New("injected published/manifests sync failure")
		var pruneRootSyncedBeforePub atomic.Bool
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if filepath.Clean(syncTarget) == "." {
				pruneRootSyncedBeforePub.Store(true)
			}
			if canonicalSnapshotPath(syncTarget) == pubDirCanon {
				return errPubSync
			}
			return syncSnapshotDir(syncTarget)
		}
		res1, err := PrunePublishedSnapshotManifests(".", 1, time.Hour)
		if !errors.Is(err, errPubSync) {
			t.Fatalf("expected first expiration to fail on published/manifests sync, got: %v", err)
		}
		if !pruneRootSyncedBeforePub.Load() {
			t.Fatal("PrunePublishedSnapshotManifests('.') did not sync literal root '.' before expiring published manifest")
		}
		if res1 == nil || res1.Deleted != 1 {
			t.Fatalf("expected first expiration to unlink 1 expired published manifest before sync error, got %+v", res1)
		}
		if _, statErr := os.Stat(filepath.Join(dir, cat1.ManifestPath)); !os.IsNotExist(statErr) {
			t.Fatalf("expected expired published manifest %q to be physically absent after attempt 1, statErr=%v", cat1.ManifestPath, statErr)
		}
		// Attempt 2: cat1 is already unlinked (Deleted == 0), yet published/manifests
		// sync STILL fails -> zero-delete retry MUST STILL FAIL!
		res2, err := PrunePublishedSnapshotManifests(".", 1, time.Hour)
		if !errors.Is(err, errPubSync) {
			t.Fatalf("expected zero-delete retry to STILL fail while published/manifests sync fails, got: %v", err)
		}
		if res2 == nil || res2.Deleted != 0 {
			t.Fatalf("expected zero-delete retry Deleted=0, got %+v", res2)
		}
		// PruneRetiredSegmentFiles MUST ALSO refuse to reclaim refs1 while published/manifests sync fails!
		if _, err := PruneRetiredSegmentFiles("."); !errors.Is(err, errPubSync) {
			t.Fatalf("expected PruneRetiredSegmentFiles to fail closed while published/manifests sync fails, got: %v", err)
		}
		for _, r := range refs1 {
			if _, statErr := os.Stat(filepath.Join(dir, r.Path)); statErr != nil {
				t.Fatalf("PruneRetired deleted retired file %q despite published/manifests sync failure: %v", r.Path, statErr)
			}
		}

		// Restore sync -> retry verifies literal "." is synced and succeeds with Deleted=0!
		var syncedDot atomic.Bool
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if filepath.Clean(syncTarget) == "." {
				syncedDot.Store(true)
			}
			return syncSnapshotDir(syncTarget)
		}
		res3, err := PrunePublishedSnapshotManifests(".", 1, time.Hour)
		if err != nil {
			t.Fatalf("PrunePublishedSnapshotManifests('.') retry with working sync: %v", err)
		}
		if res3.Deleted != 0 {
			t.Fatalf("expected final sync-recovery retry Deleted=0, got %+v", res3)
		}
		if !syncedDot.Load() {
			t.Fatal("PrunePublishedSnapshotManifests('.') skipped syncing literal root '.'")
		}
	})

	// P2-A: Concurrent WriteManifestProgressStages is strictly monotonic, and
	// superseded prepared latest retry skips stale StageSnapshotLatestBuild.
	t.Run("p2_a_monotonic_concurrent_progress_and_superseded_latest_retry", func(t *testing.T) {
		// (a) Concurrent WriteManifestProgressStages never regresses any stage!
		progDB := rawdb.NewMemoryDatabase()
		defer progDB.Close()
		var wg sync.WaitGroup
		for i := 1; i <= 20; i++ {
			v := uint64(i * 10)
			wg.Add(1)
			go func(tx uint64) {
				defer wg.Done()
				if err := WriteManifestProgressStages(progDB, &Progress{
					LatestBuildTxNum:   tx,
					HistoryBuildTxNum:  tx,
					AccessorBuildTxNum: tx,
					HotPruneTxNum:      tx / 2,
				}); err != nil {
					t.Errorf("WriteManifestProgressStages(%d): %v", tx, err)
				}
			}(v)
		}
		wg.Wait()
		// Explicitly replay a stale lower Progress after 200 was committed!
		if err := WriteManifestProgressStages(progDB, &Progress{
			LatestBuildTxNum:   10,
			HistoryBuildTxNum:  10,
			AccessorBuildTxNum: 10,
			HotPruneTxNum:      5,
		}); err != nil {
			t.Fatalf("stale WriteManifestProgressStages: %v", err)
		}
		for _, check := range []struct {
			stage rawdb.StageID
			want  uint64
		}{
			{rawdb.StageSnapshotLatest, 200},
			{rawdb.StageSnapshotHistory, 200},
			{rawdb.StageSnapshotAccessor, 200},
			{rawdb.StageSnapshotHotPrune, 100},
		} {
			row, exists, err := rawdb.ReadStageProgressRow(progDB, check.stage)
			if err != nil || !exists || row.BlockNum != check.want {
				t.Fatalf("monotonic stage %s regressed: row=%+v exists=%v err=%v want=%d", check.stage, row, exists, err, check.want)
			}
		}

		// (b) Superseded prepared latest cut retry MUST skip stale StageSnapshotLatestBuild!
		supDir := t.TempDir()
		owner := coldBuilderOwner(0xA6)
		baseDB := rawdb.NewMemoryDatabase()
		defer baseDB.Close()
		if err := rawdb.WriteStateAccountLatest(baseDB, owner, []byte("latest-cut-10")); err != nil {
			t.Fatal(err)
		}
		hash10 := writeColdBuilderCanonicalBlock(t, baseDB, 10)
		head10 := seedTestMuHashHead(t, baseDB, 10, 100, hash10)

		errInjected := errors.New("injected latest build stage error")
		var failOnce atomic.Bool
		failOnce.Store(true)
		faultDB := &failConditionalPutKVStore{
			KeyValueStore: baseDB,
			shouldFail: func(key []byte) error {
				if failOnce.Load() && bytes.Contains(key, []byte(rawdb.StageSnapshotLatestBuild)) {
					failOnce.Store(false)
					return errInjected
				}
				return nil
			},
		}
		chainA := &coldBuilderChain{db: faultDB, solidified: 10, canonicalHashes: map[uint64]common.Hash{10: head10.BlockHash}}
		runnerA := NewRunner(chainA, Config{
			Dir:               supDir,
			Enabled:           true,
			LatestBuildBlocks: 1,
			HistoryWindow:     1000,
			BatchBlocks:       1,
		})
		if _, _, err := runnerA.latestPassWithStatusContext(ctx); !errors.Is(err, errInjected) {
			t.Fatalf("expected Runner A attempt 1 to fail on StageSnapshotLatestBuild, got: %v", err)
		}

		// Runner B advances state & commits a NEWER latest cut at block=20, tx=200!
		if err := rawdb.WriteStateAccountLatest(baseDB, owner, []byte("latest-cut-20")); err != nil {
			t.Fatal(err)
		}
		hash20 := writeColdBuilderCanonicalBlock(t, baseDB, 20)
		head20 := seedTestMuHashHead(t, baseDB, 20, 200, hash20)
		chainB := &coldBuilderChain{db: baseDB, solidified: 20, canonicalHashes: map[uint64]common.Hash{10: head10.BlockHash, 20: head20.BlockHash}}
		runnerB := NewRunner(chainB, Config{
			Dir:               supDir,
			Enabled:           true,
			LatestBuildBlocks: 1,
			HistoryWindow:     1000,
			BatchBlocks:       1,
		})
		if built, deferred, err := runnerB.latestPassWithStatusContext(ctx); err != nil || !built || deferred {
			t.Fatalf("Runner B newer latest cut: built=%v deferred=%v err=%v", built, deferred, err)
		}

		// Runner A retries its stale block=10 cut: MUST detect supersession, clear
		// prepared, return (false, false, nil), and preserve StageSnapshotLatestBuild=20!
		built, deferred, err := runnerA.latestPassWithStatusContext(ctx)
		if err != nil || built || deferred {
			t.Fatalf("expected superseded Runner A retry to return (false, false, nil), got built=%v deferred=%v err=%v", built, deferred, err)
		}
		if runnerA.hasPendingLatest() {
			t.Fatal("expected superseded Runner A prepared cut to be cleared")
		}
		stageRow, exists, err := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSnapshotLatestBuild)
		if err != nil || !exists || stageRow.BlockNum != 20 || stageRow.BlockHash != head20.BlockHash {
			t.Fatalf("superseded Runner A regressed StageSnapshotLatestBuild: row=%+v exists=%v err=%v (want block=20 hash=%x)",
				stageRow, exists, err, head20.BlockHash)
		}
	})

	// P2-B: Identical-byte reuse vs newly created provenance preserves pre-existing
	// unreferenced files on companion failure AND removes srcTmp on reuse+sync failure.
	t.Run("p2_b_reuse_vs_create_provenance_and_zero_tmp_leak", func(t *testing.T) {
		dir := t.TempDir()
		rel := "history/reuse-sync-fail.seg"
		payload := []byte("identical-reusable-payload-bytes")
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, rel), payload, 0o644); err != nil {
			t.Fatal(err)
		}
		srcTmp := filepath.Join(dir, "history", ".src-reuse.tmp")
		if err := os.WriteFile(srcTmp, payload, 0o644); err != nil {
			t.Fatal(err)
		}
		errSync := errors.New("injected reuse dir-sync failure")
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			return errSync
		}
		scope := newPendingOutputScope(dir)
		defer scope.Release()
		outcome, err := installImmutableSnapshotFile(dir, rel, srcTmp, uint64(len(payload)), checksumBytes(payload), scope)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errSync) {
			t.Fatalf("expected injected sync error on identical reuse, got: %v", err)
		}
		if !outcome.Reused || outcome.Created || !outcome.SrcConsumed {
			t.Fatalf("unexpected outcome on identical reuse+sync failure: %+v", outcome)
		}
		// srcTmp MUST already be unlinked (zero temp-file leak!) and scope.CreatedRefs() MUST be empty!
		if _, statErr := os.Stat(srcTmp); !os.IsNotExist(statErr) {
			t.Fatalf("srcTmp leaked after identical-byte reuse + dir-sync failure: %v", statErr)
		}
		if created := scope.CreatedRefs(); len(created) != 0 {
			t.Fatalf("identical-byte reuse must NOT be recorded in CreatedRefs: %+v", created)
		}
		if got, err := os.ReadFile(filepath.Join(dir, rel)); err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("pre-existing reused file altered: err=%v", err)
		}
	})

	// P2-C: Routing writer post-rename dir-sync failure and sidecar balance-trace
	// dir-sync failure both propagate created refs and reclaim them cleanly.
	t.Run("p2_c_routing_writer_sync_failure_and_sidecar_cleanup", func(t *testing.T) {
		// (a) Routing writer's OWN post-rename dir-sync failure cleans up newly
		// created .route file AFTER refreshMetadataHistoryRoutingContext releases
		// its shared historyReadLeaseGate read lease!
		dir := t.TempDir()
		owner := coldBuilderOwner(0xA7)
		var allRefs []SegmentRef
		for tx := uint64(1); tx <= uint64(systemHistoryRoutingMaxNewSources); tx++ {
			allRefs = append(allRefs, writeStorageRoutingTestSegment(t, dir, tx, tx, storageRoutingTestChange(tx, owner, storageRoutingTestSlot(tx), fmt.Sprintf("r-%d", tx)))...)
		}
		if err := PublishManifest(dir, NewManifest(1, uint64(systemHistoryRoutingMaxNewSources), allRefs)); err != nil {
			t.Fatal(err)
		}

		errRouteSync := errors.New("injected metadata-routing post-rename dir-sync error")
		var sawRouteRename atomic.Bool
		prevRename := testBeforeImmutableCompanionRenameHook
		prevSync := syncSnapshotOutputDirHook
		testBeforeImmutableCompanionRenameHook = func(d, rel string) {
			if canonicalSnapshotPath(d) == canonicalSnapshotPath(dir) && strings.HasSuffix(rel, ".route") {
				sawRouteRename.Store(true)
			}
		}
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if sawRouteRename.Load() && canonicalSnapshotPath(syncTarget) == canonicalSnapshotPath(filepath.Join(dir, "history")) {
				return errRouteSync
			}
			return syncSnapshotDir(syncTarget)
		}
		defer func() {
			testBeforeImmutableCompanionRenameHook = prevRename
			syncSnapshotOutputDirHook = prevSync
		}()

		built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false)
		testBeforeImmutableCompanionRenameHook = prevRename
		syncSnapshotOutputDirHook = prevSync
		if built || !errors.Is(err, errRouteSync) {
			t.Fatalf("expected injected routing writer dir-sync error, got built=%v err=%v", built, err)
		}
		if !sawRouteRename.Load() {
			t.Fatal("metadata routing writer did not reach installImmutableSnapshotFile rename")
		}
		entries, err := os.ReadDir(filepath.Join(dir, "history"))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".route") {
				t.Fatalf("routing refresh leaked orphaned .route %q after writer post-rename dir-sync failure", e.Name())
			}
		}
		assertPendingOutputsEmptyForDir(t, dir)

		// (b) Balance-trace sidecar dir-sync failure reclaims newly created trace file.
		traceDir := t.TempDir()
		traceDB := rawdb.NewMemoryDatabase()
		defer traceDB.Close()
		bt := balanceTraceTestBlockTrace(1, 1000)
		if err := rawdb.WriteBlockBalanceTrace(traceDB, 1, bt); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteAccountTrace(traceDB, owner.Bytes(), 1, 500); err != nil {
			t.Fatal(err)
		}
		errTraceSync := errors.New("injected balance-trace post-rename dir-sync error")
		var sawTraceRename atomic.Bool
		testBeforeImmutableCompanionRenameHook = func(d, rel string) {
			if canonicalSnapshotPath(d) == canonicalSnapshotPath(traceDir) && strings.HasPrefix(rel, "trace/") {
				sawTraceRename.Store(true)
			}
		}
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if sawTraceRename.Load() && canonicalSnapshotPath(syncTarget) == canonicalSnapshotPath(filepath.Join(traceDir, "trace")) {
				return errTraceSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, traceErr := NewAggregator(traceDir).BuildBalanceTraces(traceDB, 1, 1)
		testBeforeImmutableCompanionRenameHook = prevRename
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(traceErr, errTraceSync) {
			t.Fatalf("expected injected balance-trace dir-sync error, got: %v", traceErr)
		}
		if !sawTraceRename.Load() {
			t.Fatal("balance trace writer did not reach installImmutableSnapshotFile rename")
		}
		traceEntries, err := os.ReadDir(filepath.Join(traceDir, "trace"))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		for _, e := range traceEntries {
			if strings.HasSuffix(e.Name(), ".seg") {
				t.Fatalf("BuildBalanceTraces leaked orphaned trace segment %q after dir-sync failure", e.Name())
			}
		}
		assertPendingOutputsEmptyForDir(t, traceDir)
	})
}

func TestStorage11_12_Round10_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// P1-1: Delayed first-time publication of an older latest cut MUST be
	// rejected under manifestPublicationMu (errStaleLatestCut) without replacing
	// the newer manifest, regressing StageSnapshotLatestBuild, or leaking files.
	t.Run("p1_1_stale_first_time_latest_cut_rejected", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xB1)
		db := rawdb.NewMemoryDatabase()
		defer db.Close()

		// Build prepared cut A at block=10, tx=100 while solidified=5 (deferred).
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("r10-latest-cut-10")); err != nil {
			t.Fatal(err)
		}
		hash10 := writeColdBuilderCanonicalBlock(t, db, 10)
		head10 := seedTestMuHashHead(t, db, 10, 100, hash10)
		chainA := &coldBuilderChain{
			db:              db,
			solidified:      5, // defer publication of cut 10!
			canonicalHashes: map[uint64]common.Hash{10: head10.BlockHash},
		}
		runnerA := NewRunner(chainA, Config{
			Dir:               dir,
			Enabled:           true,
			LatestBuildBlocks: 1,
			HistoryWindow:     1000,
			BatchBlocks:       1,
		})
		builtA, deferredA, err := runnerA.latestPassWithStatusContext(ctx)
		if err != nil || builtA || !deferredA {
			t.Fatalf("Runner A prepare cut 10: built=%v deferred=%v err=%v", builtA, deferredA, err)
		}
		if !runnerA.hasPendingLatest() {
			t.Fatal("expected Runner A to hold pending latest cut 10")
		}
		runnerA.pendingLatestMu.Lock()
		cutACands := runnerA.pendingLatest.pending.CreatedCandidates()
		cutACreated := make([]SegmentRef, 0, len(cutACands))
		for _, cand := range cutACands {
			cutACreated = append(cutACreated, cand.ref)
		}
		runnerA.pendingLatestMu.Unlock()
		if len(cutACreated) == 0 {
			t.Fatal("expected Runner A prepared cut 10 to record created outputs")
		}

		// Runner B advances state & publishes NEWER latest cut at block=20, tx=200!
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("r10-latest-cut-20")); err != nil {
			t.Fatal(err)
		}
		hash20 := writeColdBuilderCanonicalBlock(t, db, 20)
		head20 := seedTestMuHashHead(t, db, 20, 200, hash20)
		chainB := &coldBuilderChain{
			db:              db,
			solidified:      20,
			canonicalHashes: map[uint64]common.Hash{10: head10.BlockHash, 20: head20.BlockHash},
		}
		runnerB := NewRunner(chainB, Config{
			Dir:               dir,
			Enabled:           true,
			LatestBuildBlocks: 1,
			HistoryWindow:     1000,
			BatchBlocks:       1,
		})
		if builtB, deferredB, err := runnerB.latestPassWithStatusContext(ctx); err != nil || !builtB || deferredB {
			t.Fatalf("Runner B commit cut 20: built=%v deferred=%v err=%v", builtB, deferredB, err)
		}
		mAfterB, err := LoadProductionManifest(dir)
		if err != nil || mAfterB.LatestStateTxNum != 200 {
			t.Fatalf("manifest after Runner B: m=%+v err=%v", mAfterB, err)
		}

		// Solidification advances; Runner A attempts first-time publish of stale cut 10!
		chainA.solidified = 20
		builtRetry, deferredRetry, err := runnerA.latestPassWithStatusContext(ctx)
		if !errors.Is(err, errStaleLatestCut) || builtRetry || deferredRetry {
			t.Fatalf("expected Runner A stale first-time publish to fail with errStaleLatestCut, got built=%v deferred=%v err=%v", builtRetry, deferredRetry, err)
		}
		if runnerA.hasPendingLatest() {
			t.Fatal("expected Runner A stale prepared latest cut to be cleared")
		}
		// Manifest MUST remain on cut 20 (generation and LatestStateTxNum unchanged)!
		mAfterA, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if mAfterA.LatestStateTxNum != 200 || mAfterA.Generation != mAfterB.Generation {
			t.Fatalf("stale Runner A overwrote manifest: latestTx=%d gen=%d (want latestTx=200 gen=%d)",
				mAfterA.LatestStateTxNum, mAfterA.Generation, mAfterB.Generation)
		}
		stageRow, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotLatestBuild)
		if err != nil || !exists || stageRow.BlockNum != 20 || stageRow.BlockHash != head20.BlockHash {
			t.Fatalf("StageSnapshotLatestBuild regressed: row=%+v exists=%v err=%v", stageRow, exists, err)
		}
		// Abandoned cut 10 files that are NOT active in cut 20 MUST have been reclaimed!
		activeCut20 := make(map[string]struct{}, len(mAfterA.Segments))
		for _, s := range mAfterA.Segments {
			activeCut20[s.Path] = struct{}{}
		}
		for _, c := range cutACreated {
			if _, keep := activeCut20[c.Path]; keep {
				continue
			}
			if _, statErr := os.Stat(filepath.Join(dir, c.Path)); !os.IsNotExist(statErr) {
				t.Fatalf("abandoned stale cut file %q was not reclaimed: statErr=%v", c.Path, statErr)
			}
		}
		// Direct Aggregator.BuildLatestContext with older ToTxNum=100 (on a DB whose
		// HEAD is 100) MUST also reject with errStaleLatestCut under manifestPublicationMu!
		db100 := rawdb.NewMemoryDatabase()
		defer db100.Close()
		if err := rawdb.WriteStateAccountLatest(db100, owner, []byte("r10-latest-cut-10")); err != nil {
			t.Fatal(err)
		}
		h10b := writeColdBuilderCanonicalBlock(t, db100, 10)
		seedTestMuHashHead(t, db100, 10, 100, h10b)
		if _, err := NewAggregator(dir).BuildLatestContext(ctx, db100, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 100}); !errors.Is(err, errStaleLatestCut) {
			t.Fatalf("expected BuildLatestContext(ToTxNum=100) to fail with errStaleLatestCut, got: %v", err)
		}
		// Isolate the Progress.LatestBuildTxNum-only floor (LatestStateTxNum == 0,
		// Progress.LatestBuildTxNum == 200): older ToTxNum=100 MUST still fail!
		dirProgOnly := t.TempDir()
		mProgOnly := NewManifest(0, 0, nil)
		mProgOnly.LatestStateTxNum = 0
		mProgOnly.Progress = &Progress{LatestBuildTxNum: 200}
		if err := PublishManifest(dirProgOnly, mProgOnly); err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dirProgOnly).BuildLatestContext(ctx, db100, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 100}); !errors.Is(err, errStaleLatestCut) {
			t.Fatalf("expected Progress.LatestBuildTxNum-only floor to reject ToTxNum=100 with errStaleLatestCut, got: %v", err)
		}
		assertPendingOutputsEmptyForDir(t, dir)
		assertPendingOutputsEmptyForDir(t, dirProgOnly)
	})

	// P1-2: Strict canonical root resolution rejects dangling symlinks, rejects
	// intermediate directory symlink aliases (dir/alternate -> dir/latest), and
	// verifies fd-to-path SameFile identity in promoteSnapshotSegmentPartial.
	t.Run("p1_2_strict_canonical_paths_no_intermediate_symlink_and_fetch_samefile", func(t *testing.T) {
		root := t.TempDir()
		realDir := filepath.Join(root, "real")
		if err := os.MkdirAll(filepath.Join(realDir, "latest"), 0o755); err != nil {
			t.Fatal(err)
		}
		// (a) Intermediate directory symlink dir/alternate -> dir/latest MUST be rejected!
		if err := os.Symlink(filepath.Join(realDir, "latest"), filepath.Join(realDir, "alternate")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		payload := []byte("immutable-symlink-target")
		if err := os.WriteFile(filepath.Join(realDir, "latest", "target.bt"), payload, 0o644); err != nil {
			t.Fatal(err)
		}
		tmpFile := filepath.Join(realDir, ".tmp-alias")
		if err := os.WriteFile(tmpFile, []byte("other-bytes-same-len-xxx"), 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmpFile)
		if _, err := installImmutableSnapshotFile(realDir, "alternate/target.bt", tmpFile, 24, checksumBytes([]byte("other-bytes-same-len-xxx")), nil); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected installImmutableSnapshotFile via intermediate symlink to fail, got: %v", err)
		}
		if _, err := checkImmutableDestinationAvailable(realDir, "alternate/target.bt", uint64(len(payload)), checksumBytes(payload), nil); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected checkImmutableDestinationAvailable via intermediate symlink to fail, got: %v", err)
		}
		if err := verifyPhysicalSegmentRefsExist(realDir, []SegmentRef{{Path: "alternate/target.bt", Size: uint64(len(payload)), Checksum: checksumBytes(payload)}}); !errors.Is(err, errPendingOutputPhysicalCheck) {
			t.Fatalf("expected verifyPhysicalSegmentRefsExist via intermediate symlink to fail with errPendingOutputPhysicalCheck, got: %v", err)
		}

		// (b) Dangling root symlink MUST fail closed in resolveSnapshotRootStrict,
		// installImmutableSnapshotFile, and BindHistoryStagingColdRetention!
		danglingRoot := filepath.Join(root, "dangling-root")
		if err := os.Symlink(filepath.Join(root, "nonexistent-target"), danglingRoot); err != nil {
			t.Fatal(err)
		}
		if _, err := resolveSnapshotRootStrict(danglingRoot); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected resolveSnapshotRootStrict on dangling symlink to fail, got: %v", err)
		}
		if _, err := installImmutableSnapshotFile(danglingRoot, "latest/a.bt", tmpFile, 24, checksumBytes([]byte("other-bytes-same-len-xxx")), nil); err == nil {
			t.Fatal("expected installImmutableSnapshotFile on dangling root symlink to fail")
		}
		if err := BindHistoryStagingColdRetention(danglingRoot, &rawdb.HistoryStagingManager{}); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected BindHistoryStagingColdRetention on dangling root symlink to fail, got: %v", err)
		}

		// (c) promoteSnapshotSegmentPartial detects swapped partialPath inode before promotion!
		partPath := filepath.Join(realDir, "latest", ".seg.part")
		f, err := os.Create(partPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(payload); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		// Replace partPath with a different inode while f is still open!
		if err := os.Remove(partPath); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := os.WriteFile(partPath, []byte("swapped-evil-partial-xxx"), 0o644); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		err = promoteSnapshotSegmentPartial(f, realDir, "latest/promoted.seg", partPath, "", uint64(len(payload)), checksumBytes(payload), nil)
		_ = f.Close()
		if err == nil || !strings.Contains(err.Error(), "changed identity before promotion") {
			t.Fatalf("expected promoteSnapshotSegmentPartial to reject swapped partial inode, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(realDir, "latest", "promoted.seg")); !os.IsNotExist(statErr) {
			t.Fatalf("swapped partial file was promoted unexpectedly: statErr=%v", statErr)
		}

		// (d) External tiered storage directory symlink (dir/tierA -> extDir) is
		// permitted, AND a second external symlink (dir/tierB -> extDir) shares
		// identical physical-path pending & manifest protection with tierA!
		extTierDir := t.TempDir()
		if err := os.Symlink(extTierDir, filepath.Join(realDir, "tierA")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(extTierDir, filepath.Join(realDir, "tierB")); err != nil {
			t.Fatal(err)
		}
		tierScope := newPendingOutputScope(realDir)
		defer tierScope.Release()
		tierTmpA := filepath.Join(extTierDir, ".tier-a.tmp")
		if err := os.WriteFile(tierTmpA, payload, 0o644); err != nil {
			t.Fatal(err)
		}
		if outcome, err := installImmutableSnapshotFile(realDir, "tierA/shared.seg", tierTmpA, uint64(len(payload)), checksumBytes(payload), tierScope); err != nil || !outcome.Created {
			t.Fatalf("external tiered install via tierA failed: outcome=%+v err=%v", outcome, err)
		}
		// Competing differing-byte install via tierB -> SAME physical file -> MUST BE REJECTED under pending pin!
		tierTmpB := filepath.Join(extTierDir, ".tier-b.tmp")
		if err := os.WriteFile(tierTmpB, []byte("different-tiered-bytes-x"), 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tierTmpB)
		if _, err := installImmutableSnapshotFile(realDir, "tierB/shared.seg", tierTmpB, 24, checksumBytes([]byte("different-tiered-bytes-x")), nil); err == nil || !strings.Contains(err.Error(), "refusing to overwrite immutable snapshot file") {
			t.Fatalf("expected external dual-symlink alias tierB/shared.seg to share pending physical protection with tierA/shared.seg, got: %v", err)
		}
		// Now publish a real manifest referencing tierA/shared.seg and release tierScope
		// so ONLY manifest protection (no pending pin!) guards the file: tierB/shared.seg
		// differing overwrite MUST STILL BE REJECTED!
		mTier := NewManifest(1, 1, []SegmentRef{{
			Dataset:   SegmentDatasetBalanceTrace,
			Kind:      SegmentBalanceTrace,
			FromTxNum: 1,
			ToTxNum:   1,
			Path:      "tierA/shared.seg",
			Size:      uint64(len(payload)),
			Checksum:  checksumBytes(payload),
		}})
		if err := PublishManifest(realDir, mTier); err != nil {
			t.Fatal(err)
		}
		tierScope.Release()
		if _, err := installImmutableSnapshotFile(realDir, "tierB/shared.seg", tierTmpB, 24, checksumBytes([]byte("different-tiered-bytes-x")), nil); err == nil || !strings.Contains(err.Error(), "refusing to overwrite immutable snapshot file") {
			t.Fatalf("expected external dual-symlink alias tierB/shared.seg to share MANIFEST physical protection with tierA/shared.seg after pending release, got: %v", err)
		}
	})

	// P1-3: Missing pending-pinned path rejects equal-size differing-byte
	// substitution, checksum-less manifest refs reject wildcard repair, and
	// external inode swap is caught by verifyPhysicalSegmentRefsExist SHA-256 fallback.
	t.Run("p1_3_missing_pending_owner_checksumless_manifest_and_physical_hash_check", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
			t.Fatal(err)
		}
		rel := "latest/pending-missing.bt"
		bytesA := []byte("runner-A-valid-latest-bt-payload")
		bytesB := []byte("writer-B-equal-size-evil-payload")
		if len(bytesA) != len(bytesB) {
			t.Fatalf("fixture length mismatch: %d vs %d", len(bytesA), len(bytesB))
		}
		csA := checksumBytes(bytesA)
		csB := checksumBytes(bytesB)

		// (a) Scope A pins rel with (size, csA); file is missing on disk; Writer B
		// tries to install equal-size bytesB -> REJECTED! Same bytesA -> ALLOWED!
		scopeA := newPendingOutputScope(dir)
		scopeA.PinWithIdentity(rel, uint64(len(bytesA)), csA)
		tmpB := filepath.Join(dir, ".tmp-b")
		if err := os.WriteFile(tmpB, bytesB, 0o644); err != nil {
			scopeA.Release()
			t.Fatal(err)
		}
		defer os.Remove(tmpB)
		if _, err := installImmutableSnapshotFile(dir, rel, tmpB, uint64(len(bytesB)), csB, nil); err == nil || !strings.Contains(err.Error(), "competing pending owner") {
			scopeA.Release()
			t.Fatalf("expected Writer B equal-size install into missing pending-pinned path to fail, got: %v", err)
		}
		// Identical identity (bytesA, csA) succeeds!
		tmpA := filepath.Join(dir, ".tmp-a")
		if err := os.WriteFile(tmpA, bytesA, 0o644); err != nil {
			scopeA.Release()
			t.Fatal(err)
		}
		defer os.Remove(tmpA)
		if outcome, err := installImmutableSnapshotFile(dir, rel, tmpA, uint64(len(bytesA)), csA, nil); err != nil || !outcome.Created {
			scopeA.Release()
			t.Fatalf("expected matching-identity install into missing pending-pinned path to succeed, got outcome=%+v err=%v", outcome, err)
		}
		// Verify fast-path physical verification succeeds on uninterrupted inode.
		refA := SegmentRef{Path: rel, Size: uint64(len(bytesA)), Checksum: csA}
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{refA}); err != nil {
			scopeA.Release()
			t.Fatalf("verifyPhysicalSegmentRefsExist on authentic file: %v", err)
		}

		// (c) External actor deletes & replaces rel with equal-size bytesB (new inode):
		// verifyPhysicalSegmentRefsExist MUST fall back to SHA-256 and REJECT!
		if err := os.Remove(filepath.Join(dir, rel)); err != nil {
			scopeA.Release()
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, rel), bytesB, 0o644); err != nil {
			scopeA.Release()
			t.Fatal(err)
		}
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{refA}); !errors.Is(err, errPendingOutputPhysicalCheck) || !strings.Contains(err.Error(), "content mismatch") {
			scopeA.Release()
			t.Fatalf("expected verifyPhysicalSegmentRefsExist to catch equal-size external inode swap, got: %v", err)
		}
		scopeA.Release()

		// (b) Checksum-less manifest reference MUST NOT act as a wildcard on missing-file install!
		dirNoCS := t.TempDir()
		noCSRel := "trace/balance-trace-1-1.seg"
		mNoCS := NewManifest(0, 0, []SegmentRef{{
			Dataset:   SegmentDatasetBalanceTrace,
			Kind:      SegmentBalanceTrace,
			FromTxNum: 1,
			ToTxNum:   1,
			Path:      noCSRel,
			Size:      uint64(len(bytesA)),
			Checksum:  "", // checksum-less!
		}})
		if err := PublishManifest(dirNoCS, mNoCS); err != nil {
			t.Fatal(err)
		}
		tmpWildcard := filepath.Join(dirNoCS, ".tmp-wild")
		if err := os.WriteFile(tmpWildcard, bytesA, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmpWildcard)
		if _, err := installImmutableSnapshotFile(dirNoCS, noCSRel, tmpWildcard, uint64(len(bytesA)), csA, nil); err == nil || !strings.Contains(err.Error(), "without authenticated manifest checksum") {
			t.Fatalf("expected missing checksum-less manifest ref to reject wildcard install, got: %v", err)
		}
	})

	// P1-4 & P1-5: Uncoordinated Aggregator.Integrate / PublishManifest displacing
	// active staged state-history trios MUST fail closed; additive publication
	// still succeeds; MigrateHistoryV7 coordinates and rebinds; and remote staging
	// fetch rejects conflicting local chain identity.
	t.Run("p1_4_and_p1_5_staging_displacement_gate_and_chain_identity_preservation", func(t *testing.T) {
		dir := t.TempDir()
		chainA := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xA}).Hex(), ForkConfigHash: "sha256:" + strings.TrimPrefix((common.Hash{0xB}).Hex(), "0x")}
		chainB := ChainIdentity{ChainID: 2, NetworkID: 2, GenesisHash: (common.Hash{0xC}).Hex(), ForkConfigHash: "sha256:" + strings.TrimPrefix((common.Hash{0xD}).Hex(), "0x")}
		pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}

		blocks := make([]rawdb.HistoryStagingBlockProof, rawdb.StateHistoryChunkBucketBlocks)
		ranges := make([]*rawdb.StateTxRange, len(blocks))
		for i := range blocks {
			b := uint64(1024 + i)
			hash := common.Hash{byte(i), byte(i >> 8), 7}
			blocks[i] = rawdb.HistoryStagingBlockProof{Number: b, Hash: hash, BeginTxNum: b, EndTxNum: b}
			ranges[i] = &rawdb.StateTxRange{BlockNum: b, BlockHash: hash, BeginTxNum: b, EndTxNum: b}
		}
		changes := []*rawdb.StateDomainChange{
			binaryStateDomainChange(1024, 1024, 1, "r10-stg-a"),
			binaryStateDomainChange(1600, 1600, 1, "r10-stg-b"),
		}
		for _, ch := range changes {
			ch.BlockHash = blocks[int(ch.BlockNum-1024)].Hash
		}
		writeTrioIn := func(targetDir string, startIdx, endIdx int, cs []*rawdb.StateDomainChange) []SegmentRef {
			fromTx, toTx := blocks[startIdx].BeginTxNum, blocks[endIdx-1].EndTxNum
			h, idx, acc, err := writeStateDomainChangeBinaryFilesWithAccessor(targetDir, SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: fromTx, ToTxNum: toTx,
				Path: fmt.Sprintf("history/state-domain-change-%d-%d.seg", fromTx, toTx),
			}, cs, ranges[startIdx:endIdx])
			if err != nil {
				t.Fatalf("writeTrioIn [%d,%d]: %v", fromTx, toTx, err)
			}
			return []SegmentRef{h, idx, acc}
		}
		leaf1 := writeTrioIn(dir, 0, 512, changes[:1])
		leaf2 := writeTrioIn(dir, 512, 1024, changes[1:])
		localRefs := append(append([]SegmentRef(nil), leaf1...), leaf2...)
		localManifest := NewManifestForChain(1024, 2047, localRefs, chainA)
		localManifest.Generation = 2
		if err := PublishManifest(dir, localManifest); err != nil {
			t.Fatal(err)
		}

		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xA}, NetworkID: 1,
			SourceID: [32]byte{11}, TargetID: [32]byte{12},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := staging.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
			t.Fatal(err)
		}
		for _, row := range ranges {
			if err := rawdb.WriteStateTxRange(hot, row.BlockNum, row.BlockHash, row.BeginTxNum, row.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		needed := make([]bool, len(blocks))
		for i := range needed {
			needed[i] = true
		}
		spans, err := BuildHistoryStagingColdSpans(ctx, dir, localManifest, blocks, needed)
		if err != nil || len(spans) != 2 {
			t.Fatalf("BuildHistoryStagingColdSpans: len=%d err=%v", len(spans), err)
		}
		coldBinding := rawdb.HistoryStagingColdBinding{
			Version: rawdb.HistoryStagingFormatVersion, Bucket: 1, Epoch: 1, BindingEpoch: 1,
			ManifestEpoch: localManifest.Generation, Spans: spans,
		}
		if err := staging.CertifyColdRange(ctx, coldBinding, func() error {
			return VerifyHistoryStagingColdBinding(ctx, dir, localManifest, coldBinding, blocks)
		}); err != nil {
			t.Fatalf("CertifyColdRange: %v", err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatalf("BindHistoryStagingColdRetention: %v", err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// (a) P1-4: Uncoordinated Aggregator.Integrate publishing merged [1024, 2047]
		// over active staged leaf trios MUST FAIL CLOSED!
		mergedInDir := writeTrioIn(dir, 0, 1024, changes)
		if _, err := NewAggregator(dir).Integrate(1024, 2047, mergedInDir); err == nil || !strings.Contains(err.Error(), "uncoordinated publication") {
			t.Fatalf("expected uncoordinated Aggregator.Integrate displacing staged history to fail, got: %v", err)
		}
		// Uncoordinated PublishManifest replacing active staged history MUST ALSO FAIL CLOSED!
		replacedManifest := NewManifestForChain(1024, 2047, mergedInDir, chainA)
		replacedManifest.Generation = 3
		replacedManifest.Retired = append([]SegmentRef(nil), localRefs...)
		if err := PublishManifest(dir, replacedManifest); err == nil || !strings.Contains(err.Error(), "uncoordinated publication") {
			t.Fatalf("expected uncoordinated PublishManifest displacing staged history to fail, got: %v", err)
		}
		// Verify local manifest remained intact at Generation=2!
		if cur, err := LoadProductionManifest(dir); err != nil || cur.Generation != 2 {
			t.Fatalf("uncoordinated publication modified manifest: gen=%d err=%v", cur.Generation, err)
		}
		// Additive non-displacing publication (latest state) MUST STILL SUCCEED!
		latestDB := rawdb.NewMemoryDatabase()
		defer latestDB.Close()
		if err := rawdb.WriteStateAccountLatest(latestDB, coldBuilderOwner(0xB4), []byte("r10-additive-latest")); err != nil {
			t.Fatal(err)
		}
		hLat := writeColdBuilderCanonicalBlock(t, latestDB, 1)
		seedTestMuHashHead(t, latestDB, 1, 2047, hLat)
		if _, err := NewAggregator(dir).BuildLatestContext(ctx, latestDB, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 2047}); err != nil {
			t.Fatalf("additive BuildLatestContext on staging-bound dir should succeed, got: %v", err)
		}

		// (a2) Coordinated MigrateHistoryV7 on a staging-bound legacy V5 directory MUST
		// rebind the cold dependency to the migrated V8 trio and keep ready=true!
		dirV7 := t.TempDir()
		v7Refs := writeTrioIn(dirV7, 0, 1024, changes)
		mV7 := NewManifestForChain(1024, 2047, v7Refs, chainA)
		mV7.Generation = 2
		if err := PublishManifest(dirV7, mV7); err != nil {
			t.Fatal(err)
		}
		stageRootV7 := t.TempDir()
		hotV7, err := rawdb.NewPebbleDB(filepath.Join(stageRootV7, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hotV7.Close()
		stageV7, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRootV7, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stageV7.Close()
		stagingV7, err := rawdb.NewHistoryStagingManager(hotV7, stageV7, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xA}, NetworkID: 1,
			SourceID: [32]byte{21}, TargetID: [32]byte{22},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := stagingV7.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := stagingV7.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
			t.Fatal(err)
		}
		for _, row := range ranges {
			if err := rawdb.WriteStateTxRange(hotV7, row.BlockNum, row.BlockHash, row.BeginTxNum, row.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		spansV7, err := BuildHistoryStagingColdSpans(ctx, dirV7, mV7, blocks, needed)
		if err != nil || len(spansV7) != 1 {
			t.Fatalf("BuildHistoryStagingColdSpans(V7): len=%d err=%v", len(spansV7), err)
		}
		coldBindingV7 := rawdb.HistoryStagingColdBinding{
			Version: rawdb.HistoryStagingFormatVersion, Bucket: 1, Epoch: 1, BindingEpoch: 1,
			ManifestEpoch: mV7.Generation, Spans: spansV7,
		}
		if err := stagingV7.CertifyColdRange(ctx, coldBindingV7, func() error {
			return VerifyHistoryStagingColdBinding(ctx, dirV7, mV7, coldBindingV7, blocks)
		}); err != nil {
			t.Fatalf("CertifyColdRange(V7): %v", err)
		}
		if err := BindHistoryStagingColdRetention(dirV7, stagingV7); err != nil {
			t.Fatalf("BindHistoryStagingColdRetention(V7): %v", err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dirV7)) })
		migV7Res, err := MigrateHistoryV7(dirV7, HistoryV7MigrationOptions{Context: ctx})
		if err != nil || migV7Res.MigratedTrios != 1 {
			t.Fatalf("coordinated MigrateHistoryV7 on staging-bound dir failed: res=%+v err=%v", migV7Res, err)
		}
		boundV7, okV7 := historyStagingRetentionFor(dirV7)
		if !okV7 || !boundV7.isReady() {
			t.Fatalf("expected staging binding to remain ready after coordinated MigrateHistoryV7: ok=%v ready=%v", okV7, okV7 && boundV7.isReady())
		}
		mV7After, err := LoadProductionManifest(dirV7)
		if err != nil || mV7After.Generation != 3 {
			t.Fatalf("expected migrated V7 manifest generation 3, got m=%+v err=%v", mV7After, err)
		}
		// Directly verify the persisted replacement cold binding on stagingV7!
		reboundV7, hasReboundV7, err := stagingV7.ReadColdBindingAt(1, 1)
		if err != nil || !hasReboundV7 || len(reboundV7.Spans) != 1 {
			t.Fatalf("ReadColdBindingAt(1,1) after MigrateHistoryV7: has=%v binding=%+v err=%v", hasReboundV7, reboundV7, err)
		}
		if reboundV7.ManifestEpoch != mV7After.Generation {
			t.Fatalf("persisted replacement cold binding ManifestEpoch=%d, want %d", reboundV7.ManifestEpoch, mV7After.Generation)
		}
		if reboundV7.Spans[0].ContentID == coldBindingV7.Spans[0].ContentID {
			t.Fatalf("persisted cold binding ContentID did not update from legacy V5 trio %x", coldBindingV7.Spans[0].ContentID)
		}
		_, newActiveIDsV7, err := activeHistoryStagingTrios(mV7After)
		if err != nil || len(newActiveIDsV7) != 1 || reboundV7.Spans[0].ContentID != newActiveIDsV7[0] {
			t.Fatalf("persisted cold binding ContentID=%x does not match migrated V8 trio %x (err=%v)",
				reboundV7.Spans[0].ContentID, newActiveIDsV7, err)
		}

		// (b) P1-5: Staging-bound dir on chainA with a FRESH ZERO-BINDING staging
		// manager MUST reject signed remote manifest for different chainB!
		dirChainA := t.TempDir()
		if err := PublishManifest(dirChainA, NewManifestForChain(0, 0, nil, chainA)); err != nil {
			t.Fatal(err)
		}
		stageRootFresh := t.TempDir()
		hotFresh, err := rawdb.NewPebbleDB(filepath.Join(stageRootFresh, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hotFresh.Close()
		stageFresh, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRootFresh, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stageFresh.Close()
		stagingFresh, err := rawdb.NewHistoryStagingManager(hotFresh, stageFresh, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xA}, NetworkID: 1,
			SourceID: [32]byte{31}, TargetID: [32]byte{32},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := stagingFresh.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dirChainA, stagingFresh); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dirChainA)) })

		remoteChainB := t.TempDir()
		mChainB := NewManifestForChain(0, 0, nil, chainB)
		mChainB.Generation = 5
		if err := PublishManifest(remoteChainB, mChainB); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(remoteChainB, privKey); err != nil {
			t.Fatal(err)
		}
		srvChainB := httptest.NewServer(http.FileServer(http.Dir(remoteChainB)))
		defer srvChainB.Close()
		if _, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			BaseURL:     srvChainB.URL,
			Dir:         dirChainA,
			HTTPClient:  srvChainB.Client(),
			Expected:    chainB,
			TrustedKeys: []ed25519.PublicKey{pubKey},
		}); err == nil || !strings.Contains(err.Error(), "chain identity conflicts with local staged manifest") {
			t.Fatalf("expected remote staging fetch with conflicting chain identity to be rejected, got: %v", err)
		}
		curA, err := LoadProductionManifest(dirChainA)
		if err != nil || curA.Chain == nil || curA.Chain.ChainID != chainA.ChainID {
			t.Fatalf("conflicting remote fetch corrupted local chainA manifest: m=%+v err=%v", curA, err)
		}
	})

	// P1-6: Offline reference migration journal-resume syncs root + published
	// manifests BEFORE unlinking old sources, and adoptionInstall existing-file
	// retry syncs nested directory ancestry.
	t.Run("p1_6_reference_migration_resume_sync_and_adoption_reuse_sync", func(t *testing.T) {
		// (a) Journal-resumed MigrateHistoryReferenceContext MUST sync root dir
		// BEFORE unlinking j.Old!
		dir, trios, _ := referenceMigrationFixture(t, 1)
		j, next := referenceMigrationPending(t, dir, trios[0])
		if err := PublishManifest(dir, next); err != nil {
			t.Fatal(err)
		}
		errRootSync := errors.New("injected root sync failure before source unlink")
		rootCanon := canonicalSnapshotPath(dir)
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == rootCanon {
				return errRootSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err := MigrateHistoryReferenceContext(ctx, dir, HistoryReferenceMigrationOptions{MaxTrios: 1})
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errRootSync) {
			t.Fatalf("expected journal-resumed migration to fail on root sync before unlink, got: %v", err)
		}
		// ALL old source files MUST still exist on disk!
		referenceMigrationAssertOldPresent(t, dir, j.Old)

		// Also verify historyReferenceMigrationNoLeases fails closed on published/manifests sync error!
		if err := os.MkdirAll(filepath.Join(dir, SnapshotPublishedDir), 0o755); err != nil {
			t.Fatal(err)
		}
		errPubSync := errors.New("injected published dir sync failure")
		pubCanon := canonicalSnapshotPath(filepath.Join(dir, SnapshotPublishedDir))
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == pubCanon {
				return errPubSync
			}
			return syncSnapshotDir(syncTarget)
		}
		if err := historyReferenceMigrationNoLeases(dir, j.Old); !errors.Is(err, errPubSync) {
			syncSnapshotOutputDirHook = prevSync
			t.Fatalf("expected historyReferenceMigrationNoLeases to fail on published/manifests sync error, got: %v", err)
		}
		syncSnapshotOutputDirHook = prevSync
		// Restore sync -> resumed migration now succeeds cleanly!
		res, err := MigrateHistoryReferenceContext(ctx, dir, HistoryReferenceMigrationOptions{MaxTrios: 1})
		if err != nil || !res.ResumedJournal || res.CompletedTrios != 1 {
			t.Fatalf("expected resumed migration to succeed once sync restored, got res=%+v err=%v", res, err)
		}

		// (b) adoptionInstall existing-file match MUST still sync nested directory ancestry!
		adoptSrc := t.TempDir()
		adoptDst := t.TempDir()
		nestedRel := "history/v11/adopted-test.kv"
		payload := []byte("adopted-accessor-bytes-r10")
		if err := os.MkdirAll(filepath.Join(adoptSrc, "history", "v11"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(adoptDst, "history", "v11"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(adoptSrc, nestedRel), payload, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(adoptDst, nestedRel), payload, 0o644); err != nil {
			t.Fatal(err)
		}
		ref := SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor,
			FromTxNum: 1, ToTxNum: 1, Path: nestedRel,
			Size: uint64(len(payload)), Checksum: checksumBytes(payload),
		}
		errNestedSync := errors.New("injected nested adoption dir sync error")
		nestedCanon := canonicalSnapshotPath(filepath.Join(adoptDst, "history", "v11"))
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == nestedCanon {
				return errNestedSync
			}
			return syncSnapshotDir(syncTarget)
		}
		err = adoptionInstall(ctx, adoptSrc, adoptDst, ref, ref, false)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errNestedSync) {
			t.Fatalf("expected adoptionInstall existing-file reuse to enforce nested dir sync, got: %v", err)
		}
	})

	// P2-1: Compaction pre-rename failure MUST preserve pre-existing reused
	// output files while reclaiming newly created companion files.
	t.Run("p2_1_compaction_preserves_preexisting_reused_outputs_on_failure", func(t *testing.T) {
		dir := t.TempDir()
		c1 := []*rawdb.StateDomainChange{binaryStateDomainChange(1, 1, 1, "p21-k1")}
		c2 := []*rawdb.StateDomainChange{binaryStateDomainChange(2, 2, 1, "p21-k2")}
		r1 := []*rawdb.StateTxRange{{BlockNum: 1, BlockHash: common.Hash{1}, BeginTxNum: 1, EndTxNum: 1}}
		r2 := []*rawdb.StateTxRange{{BlockNum: 2, BlockHash: common.Hash{2}, BeginTxNum: 2, EndTxNum: 2}}
		h1, i1, a1, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1,
			Path: "history/state-domain-change-1-1.seg",
		}, c1, r1)
		if err != nil {
			t.Fatal(err)
		}
		h2, i2, a2, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 2, ToTxNum: 2,
			Path: "history/state-domain-change-2-2.seg",
		}, c2, r2)
		if err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 2, []SegmentRef{h1, i1, a1, h2, i2, a2})
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		// Probe the REAL compaction V6 output trio on a throwaway copy of dir so we
		// pre-install the EXACT content-addressed V6 .seg file (not a V5 fixture!).
		probeCompactDir := t.TempDir()
		for _, r := range m.Segments {
			raw, readErr := os.ReadFile(filepath.Join(dir, r.Path))
			if readErr != nil {
				t.Fatal(readErr)
			}
			dst := filepath.Join(probeCompactDir, r.Path)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(dst, raw, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := PublishManifest(probeCompactDir, cloneManifest(m)); err != nil {
			t.Fatal(err)
		}
		if _, err := CompactHistoryDomainContext(ctx, probeCompactDir, SegmentDatasetStateDomainChange, CompactionConfig{MaxSteps: 2}); err != nil {
			t.Fatalf("probe CompactHistoryDomainContext: %v", err)
		}
		probeCompactM, err := LoadProductionManifest(probeCompactDir)
		if err != nil {
			t.Fatal(err)
		}
		var realSegRef, realIdxRef, realAccRef SegmentRef
		for _, s := range probeCompactM.Segments {
			if s.Dataset != SegmentDatasetStateDomainChange || s.FromTxNum != 1 || s.ToTxNum != 2 {
				continue
			}
			switch s.Kind {
			case SegmentHistory:
				realSegRef = s
			case SegmentInverted:
				realIdxRef = s
			case SegmentAccessor:
				realAccRef = s
			}
		}
		if realSegRef.Path == "" || realAccRef.Path == "" {
			t.Fatalf("probe compaction did not produce merged [1,2] pair: %+v", probeCompactM.Segments)
		}
		// Copy ONLY the real merged .seg bytes into dir ahead of compaction so
		// compaction REUSES realSegRef and CREATES realAccRef!
		realSegBytes, err := os.ReadFile(filepath.Join(probeCompactDir, realSegRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		realSegDst := filepath.Join(dir, realSegRef.Path)
		if err := os.MkdirAll(filepath.Dir(realSegDst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(realSegDst, realSegBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		for _, p := range []string{realAccRef.Path} {
			if _, statErr := os.Stat(filepath.Join(dir, p)); !os.IsNotExist(statErr) {
				t.Fatalf("expected companion %q to be absent before compaction, got statErr=%v", p, statErr)
			}
		}

		// Force compaction publication to fail pre-rename by advancing manifest
		// generation in testBeforeCompactionIntegrateHook; also assert all 3 real
		// V6 output files exist right before publish!
		var hookErr atomic.Value
		var hookSawAllThree atomic.Bool
		prevHook := testBeforeCompactionIntegrateHook
		testBeforeCompactionIntegrateHook = func(d string) {
			if canonicalSnapshotPath(d) != canonicalSnapshotPath(dir) {
				return
			}
			allPresent := true
			for _, p := range []string{realSegRef.Path, realIdxRef.Path, realAccRef.Path} {
				if _, statErr := os.Stat(filepath.Join(dir, p)); statErr != nil {
					allPresent = false
					break
				}
			}
			hookSawAllThree.Store(allPresent)
			bumped := cloneManifest(m)
			bumped.Generation = m.Generation + 1
			bumped.Segments = []SegmentRef{h1, i1, a1} // drop h2 so compaction target check fails pre-rename!
			if pubErr := PublishManifest(dir, bumped); pubErr != nil {
				hookErr.Store(pubErr)
			}
		}
		defer func() { testBeforeCompactionIntegrateHook = prevHook }()

		cfg := CompactionConfig{MaxSteps: 2}
		_, compactErr := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, cfg)
		testBeforeCompactionIntegrateHook = prevHook
		if v := hookErr.Load(); v != nil {
			t.Fatalf("competing PublishManifest inside compaction hook failed: %v", v)
		}
		if !hookSawAllThree.Load() {
			t.Fatalf("compaction did not produce expected real V6 trio (%q, %q, %q) before publish hook",
				realSegRef.Path, realIdxRef.Path, realAccRef.Path)
		}
		if compactErr == nil || !strings.Contains(compactErr.Error(), "no longer active at manifest generation") {
			t.Fatalf("expected compaction to fail pre-rename with stale-target error, got: %v", compactErr)
		}

		// The pre-existing reused REAL V6 .seg file MUST survive with exact bytes!
		gotSegBytes, readErr := os.ReadFile(realSegDst)
		if readErr != nil || !bytes.Equal(gotSegBytes, realSegBytes) {
			t.Fatalf("compaction failure deleted/altered pre-existing reused real V6 .seg %q: err=%v len=%d/%d",
				realSegRef.Path, readErr, len(gotSegBytes), len(realSegBytes))
		}
		// Newly created companion files MUST have been reclaimed!
		for _, createdPath := range []string{realIdxRef.Path, realAccRef.Path} {
			if createdPath == "" {
				continue
			}
			if _, statErr := os.Stat(filepath.Join(dir, createdPath)); !os.IsNotExist(statErr) {
				t.Fatalf("compaction failure leaked newly created companion %q: statErr=%v", createdPath, statErr)
			}
		}
		assertPendingOutputsEmptyForDir(t, dir)

		// (b) MigrateHistoryV7 pre-rename failure MUST preserve a pre-existing
		// reused v8 .seg file while reclaiming newly created .idx/.kv files!
		// Uses concurrent staging registration (permission-independent, runs even as root)
		// triggered only once ALL 3 exact expected V8 filenames exist on disk!
		{
			t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
			migDir := t.TempDir()
			owner := coldBuilderOwner(0xB9)
			refs := writeStorageRoutingTestSegment(t, migDir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "v7-reuse"))
			var idxRef SegmentRef
			for _, r := range refs {
				if r.Kind == SegmentInverted {
					idxRef = r
				}
			}
			v7Bytes := buildUnpagedV7IndexBytesForSingleTx(t, ctx, migDir, idxRef.Path)
			if err := os.WriteFile(filepath.Join(migDir, idxRef.Path), v7Bytes, 0o644); err != nil {
				t.Fatal(err)
			}
			for i := range refs {
				if refs[i].Kind == SegmentInverted {
					refs[i].Size = uint64(len(v7Bytes))
					refs[i].Checksum = checksumBytes(v7Bytes)
				}
			}
			mOrig := NewManifest(1, 1, refs)
			if err := PublishManifest(migDir, mOrig); err != nil {
				t.Fatal(err)
			}
			// Run a throwaway V7 migration in a copy to obtain the exact deterministic
			// v8 .seg filename and bytes, then pre-install ONLY that .seg in migDir!
			probeDir := t.TempDir()
			for _, r := range refs {
				raw, readErr := os.ReadFile(filepath.Join(migDir, r.Path))
				if readErr != nil {
					t.Fatal(readErr)
				}
				dst := filepath.Join(probeDir, r.Path)
				if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dst, raw, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := PublishManifest(probeDir, cloneManifest(mOrig)); err != nil {
				t.Fatal(err)
			}
			if _, err := MigrateHistoryV7(probeDir, HistoryV7MigrationOptions{Context: ctx}); err != nil {
				t.Fatalf("probe MigrateHistoryV7: %v", err)
			}
			probeM, err := LoadProductionManifest(probeDir)
			if err != nil {
				t.Fatal(err)
			}
			var reusedSegPath string
			var reusedSegBytes []byte
			var createdCompPaths []string
			for _, s := range probeM.Segments {
				if s.Kind == SegmentHistory {
					reusedSegPath = s.Path
					raw, readErr := os.ReadFile(filepath.Join(probeDir, s.Path))
					if readErr != nil {
						t.Fatal(readErr)
					}
					reusedSegBytes = raw
					dst := filepath.Join(migDir, s.Path)
					if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(dst, raw, 0o644); err != nil {
						t.Fatal(err)
					}
				} else if s.Kind == SegmentInverted || s.Kind == SegmentAccessor {
					createdCompPaths = append(createdCompPaths, s.Path)
				}
			}
			if reusedSegPath == "" || len(createdCompPaths) != 2 {
				t.Fatalf("probe V7 migration did not produce expected v8 trio: %+v", probeM.Segments)
			}
			expectedV8Paths := append([]string{reusedSegPath}, createdCompPaths...)
			var injectedFail atomic.Bool
			migSubCanon := canonicalSnapshotPath(filepath.Dir(filepath.Join(migDir, reusedSegPath)))
			prevSync := syncSnapshotOutputDirHook
			syncSnapshotOutputDirHook = func(syncTarget string) error {
				if err := syncSnapshotDir(syncTarget); err != nil {
					return err
				}
				if canonicalSnapshotPath(syncTarget) == migSubCanon && !injectedFail.Load() {
					allExactPresent := true
					for _, p := range expectedV8Paths {
						if _, statErr := os.Stat(filepath.Join(migDir, p)); statErr != nil {
							allExactPresent = false
							break
						}
					}
					if allExactPresent && injectedFail.CompareAndSwap(false, true) {
						historyStagingRetention.Store(historyStagingRetentionKey(migDir), &historyStagingRetentionBinding{ready: false})
					}
				}
				return nil
			}
			t.Cleanup(func() {
				syncSnapshotOutputDirHook = prevSync
				historyStagingRetention.Delete(historyStagingRetentionKey(migDir))
			})
			_, migErr := MigrateHistoryV7(migDir, HistoryV7MigrationOptions{Context: ctx})
			historyStagingRetention.Delete(historyStagingRetentionKey(migDir))
			syncSnapshotOutputDirHook = prevSync
			if !injectedFail.Load() {
				t.Fatal("V7 migration did not produce all 3 exact expected V8 filenames before publish")
			}
			if migErr == nil || !strings.Contains(migErr.Error(), "history staging cold dependencies not reconciled") {
				t.Fatalf("expected MigrateHistoryV7 pre-rename staging-not-ready failure, got: %v", migErr)
			}
			// Pre-existing reused .seg MUST survive with exact bytes; newly created companions MUST be reclaimed!
			gotV8Seg, readErr := os.ReadFile(filepath.Join(migDir, reusedSegPath))
			if readErr != nil || !bytes.Equal(gotV8Seg, reusedSegBytes) {
				t.Fatalf("MigrateHistoryV7 pre-rename failure deleted/altered pre-existing reused .seg %q: err=%v", reusedSegPath, readErr)
			}
			for _, cp := range createdCompPaths {
				if _, statErr := os.Stat(filepath.Join(migDir, cp)); !os.IsNotExist(statErr) {
					t.Fatalf("MigrateHistoryV7 pre-rename failure leaked newly created companion %q: statErr=%v", cp, statErr)
				}
			}
			assertPendingOutputsEmptyForDir(t, migDir)
		}
	})

	// P2-2: Ownership ABA race — Writer A's cleanup carrying authenticated
	// (Size, Checksum) MUST NOT delete Writer B's replacement bytes installed at
	// the same path after A released its pending pin.
	t.Run("p2_2_cleanup_aba_preserves_other_writer_replacement", func(t *testing.T) {
		dir := t.TempDir()
		rel := "history/aba-target.seg"
		bytesA := []byte("writer-A-created-bytes-12345678")
		bytesB := []byte("writer-B-replacement-bytes-9999")
		if len(bytesA) != len(bytesB) {
			t.Fatalf("expected equal-length ABA payloads: %d vs %d", len(bytesA), len(bytesB))
		}
		scopeA := newPendingOutputScope(dir)
		tmpA := filepath.Join(dir, ".aba-a.tmp")
		if err := os.WriteFile(tmpA, bytesA, 0o644); err != nil {
			scopeA.Release()
			t.Fatal(err)
		}
		if outcome, err := installImmutableSnapshotFile(dir, rel, tmpA, uint64(len(bytesA)), checksumBytes(bytesA), scopeA); err != nil || !outcome.Created {
			scopeA.Release()
			t.Fatalf("install A: outcome=%+v err=%v", outcome, err)
		}
		createdByA := scopeA.CreatedRefs()
		if len(createdByA) != 1 || createdByA[0].Checksum == "" || createdByA[0].Size != uint64(len(bytesA)) {
			scopeA.Release()
			t.Fatalf("expected CreatedRefs to retain authenticated (Size, Checksum), got: %+v", createdByA)
		}
		// Writer A releases its pin before running cleanup.
		scopeA.Release()

		// Writer B replaces unreferenced path X with different equal-size bytesB and finishes!
		tmpB := filepath.Join(dir, ".aba-b.tmp")
		if err := os.WriteFile(tmpB, bytesB, 0o644); err != nil {
			t.Fatal(err)
		}
		if outcome, err := installImmutableSnapshotFile(dir, rel, tmpB, uint64(len(bytesB)), checksumBytes(bytesB), nil); err != nil || !outcome.Created {
			t.Fatalf("install B: outcome=%+v err=%v", outcome, err)
		}

		// Writer A now runs delayed cleanup with createdByA[0] -> MUST preserve Writer B's bytesB!
		removeUnreferencedBuiltRoutingFile(dir, nil, createdByA[0])
		got, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil || !bytes.Equal(got, bytesB) {
			t.Fatalf("Writer A ABA cleanup corrupted/deleted Writer B's replacement: got=%q err=%v", got, err)
		}

		// Cleanup matching Writer B's exact identity DOES unlink the unreferenced file!
		removeUnreferencedBuiltRoutingFile(dir, nil, SegmentRef{Path: rel, Size: uint64(len(bytesB)), Checksum: checksumBytes(bytesB)})
		if _, statErr := os.Stat(filepath.Join(dir, rel)); !os.IsNotExist(statErr) {
			t.Fatalf("identity-matched cleanup did not remove unreferenced file: statErr=%v", statErr)
		}
	})

	// P2-3: Chain freezer multi-companion cleanup, standalone JSON/bloom/routing
	// sync-failure cleanup, and V4 event migration failure cleanup leave ZERO orphans.
	t.Run("p2_3_chain_freezer_standalone_writers_and_v4_migrate_failure_cleanup", func(t *testing.T) {
		// (a) BuildChainFreezerWithOptions: fail dir sync on 3rd file (chain-index)
		// -> 1st (freezer) and 2nd (accessor) created files MUST be reclaimed!
		root := t.TempDir()
		src := openChainFreezerTestStore(t, filepath.Join(root, "src"))
		defer src.Close()
		appendChainFreezerRawRows(t, src, []chainFreezerRawTestRow{
			{block: canonicalBoundaryTestBlock(t, 0)},
			{block: canonicalBoundaryTestBlock(t, 1)},
		})
		cfDir := filepath.Join(root, "cf")
		if err := os.MkdirAll(cfDir, 0o755); err != nil {
			t.Fatal(err)
		}
		errThirdSync := errors.New("injected chain-index dir sync failure")
		var chainSyncCount atomic.Int32
		chainSubCanon := canonicalSnapshotPath(filepath.Join(cfDir, "chain"))
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == chainSubCanon {
				if chainSyncCount.Add(1) == 3 {
					return errThirdSync
				}
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err := NewAggregator(cfDir).BuildChainFreezerWithOptions(src, 0, 1, AggregatorBuildChainFreezerOptions{})
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errThirdSync) {
			t.Fatalf("expected BuildChainFreezerWithOptions to fail on 3rd file sync, got: %v", err)
		}
		entries, readErr := os.ReadDir(filepath.Join(cfDir, "chain"))
		if readErr != nil && !os.IsNotExist(readErr) {
			t.Fatalf("ReadDir(cf/chain): %v", readErr)
		}
		for _, e := range entries {
			if !strings.HasPrefix(e.Name(), ".") {
				t.Fatalf("BuildChainFreezerWithOptions leaked orphaned chain file %q after 3rd-file sync failure", e.Name())
			}
		}

		// (b) Standalone WriteLatestSegment & WriteStateDomainChangeSegment reclaim
		// newly created file on post-rename sync failure!
		stDir := t.TempDir()
		owner := coldBuilderOwner(0xB3)
		errStandaloneSync := errors.New("injected standalone sync error")
		latestSubCanon := canonicalSnapshotPath(filepath.Join(stDir, "latest"))
		histSubCanon := canonicalSnapshotPath(filepath.Join(stDir, "history"))
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			c := canonicalSnapshotPath(syncTarget)
			if c == latestSubCanon || c == histSubCanon {
				return errStandaloneSync
			}
			return syncSnapshotDir(syncTarget)
		}
		if _, err := WriteLatestSegment(stDir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 1, Path: "latest/standalone-sync.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("val")}}); !errors.Is(err, errStandaloneSync) {
			syncSnapshotOutputDirHook = prevSync
			t.Fatalf("expected standalone WriteLatestSegment sync error, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(stDir, "latest/standalone-sync.json")); !os.IsNotExist(statErr) {
			syncSnapshotOutputDirHook = prevSync
			t.Fatalf("standalone WriteLatestSegment leaked file after sync failure: statErr=%v", statErr)
		}
		if _, err := WriteStateDomainChangeSegment(stDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history/standalone-hist.json",
		}, []*rawdb.StateDomainChange{binaryStateDomainChange(1, 1, 1, "st-k")}); !errors.Is(err, errStandaloneSync) {
			syncSnapshotOutputDirHook = prevSync
			t.Fatalf("expected standalone WriteStateDomainChangeSegment sync error, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(stDir, "history/standalone-hist.json")); !os.IsNotExist(statErr) {
			syncSnapshotOutputDirHook = prevSync
			t.Fatalf("standalone WriteStateDomainChangeSegment leaked file after sync failure: statErr=%v", statErr)
		}
		syncSnapshotOutputDirHook = prevSync

		// (c) Standalone BuildSectionBloomSegmentFromDB reclaims file on sync error!
		blDir := t.TempDir()
		blDB := rawdb.NewMemoryDatabase()
		defer blDB.Close()
		blSubCanon := canonicalSnapshotPath(filepath.Join(blDir, "log"))
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == blSubCanon {
				return errStandaloneSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = BuildSectionBloomSegmentFromDB(blDB, blDir, SectionBloomSegmentPath(0, 2047), 0, 2047)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errStandaloneSync) {
			t.Fatalf("expected standalone BuildSectionBloomSegmentFromDB sync error, got: %v", err)
		}
		blEntries, blReadErr := os.ReadDir(filepath.Join(blDir, "log"))
		if blReadErr != nil && !os.IsNotExist(blReadErr) {
			t.Fatalf("ReadDir(bl/log): %v", blReadErr)
		}
		for _, e := range blEntries {
			if strings.HasSuffix(e.Name(), ".seg") {
				t.Fatalf("standalone BuildSectionBloomSegmentFromDB leaked %q after sync failure", e.Name())
			}
		}

		// (d) MigrateEventLogsV4 reclaims newly created V4 .seg if V4 index build sync fails!
		evDir := t.TempDir()
		if _, err := NewAggregator(evDir).BuildEventLogsFromReaderWithBuildOptions(
			&mutatingEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: makeTestEventLogRows(1, 2)}},
			1, 2, EventLogBuildOptions{Version: EventLogSegmentVersion},
		); err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(evDir).BuildEventLogsFromReaderWithBuildOptions(
			&mutatingEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: makeTestEventLogRows(3, 4)}},
			3, 4, EventLogBuildOptions{Version: EventLogSegmentVersion},
		); err != nil {
			t.Fatal(err)
		}
		evBeforeM, err := LoadProductionManifest(evDir)
		if err != nil {
			t.Fatal(err)
		}
		allowed := make(map[string]bool, len(evBeforeM.Segments))
		for _, s := range evBeforeM.Segments {
			allowed[filepath.Base(s.Path)] = true
		}
		errIdxSync := errors.New("injected V4 migration index dir sync failure")
		var evLogSyncCount atomic.Int32
		evLogDirCanon := canonicalSnapshotPath(filepath.Join(evDir, "log"))
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == evLogDirCanon {
				// 1st sync is V4 main .seg (succeeds); 2nd sync is V4 .idx (fails!).
				if evLogSyncCount.Add(1) == 2 {
					return errIdxSync
				}
			}
			return syncSnapshotDir(syncTarget)
		}
		_, migV4Err := MigrateEventLogsV4(evDir, EventLogV4MigrationOptions{FromBlock: 1, Merge: 2, Publish: true})
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(migV4Err, errIdxSync) {
			t.Fatalf("expected MigrateEventLogsV4 to fail on V4 index sync, got: %v", migV4Err)
		}
		// Only the original source files should remain in evDir/log/ — newly
		// created V4 merged [1,4] .seg and .idx MUST have been reclaimed!
		evEntries, evReadErr := os.ReadDir(filepath.Join(evDir, "log"))
		if evReadErr != nil {
			t.Fatalf("ReadDir(ev/log): %v", evReadErr)
		}
		for _, e := range evEntries {
			if !strings.HasPrefix(e.Name(), ".") && !allowed[e.Name()] {
				t.Fatalf("MigrateEventLogsV4 leaked newly created file %q after index sync failure", e.Name())
			}
		}
		assertPendingOutputsEmptyForDir(t, evDir)

		// (e) Standalone routing writer (writeMetadataHistoryRoutingPage) reclaims
		// newly created .route file on post-rename dir sync failure!
		rtDir := t.TempDir()
		rtSubCanon := canonicalSnapshotPath(filepath.Join(rtDir, "history"))
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == rtSubCanon {
				return errStandaloneSync
			}
			return syncSnapshotDir(syncTarget)
		}
		var sampleID [32]byte
		sampleID[0] = 0x5A
		_, _, rtErr := writeMetadataHistoryRoutingPage(ctx, rtDir, 1, 1, map[[32]byte]metadataSourceFilter{
			sampleID: {count: 0},
		})
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(rtErr, errStandaloneSync) {
			t.Fatalf("expected standalone writeMetadataHistoryRoutingPage sync error, got: %v", rtErr)
		}
		rtEntries, rtReadErr := os.ReadDir(filepath.Join(rtDir, "history"))
		if rtReadErr != nil && !os.IsNotExist(rtReadErr) {
			t.Fatalf("ReadDir(rt/history): %v", rtReadErr)
		}
		for _, e := range rtEntries {
			if !strings.HasPrefix(e.Name(), ".") {
				t.Fatalf("standalone writeMetadataHistoryRoutingPage leaked %q after sync failure", e.Name())
			}
		}
		assertPendingOutputsEmptyForDir(t, rtDir)
	})

	// P2-4: Abandoned preparedLatestCut reclaims newly created files on
	// ClearPendingLatest / ctx cancel / canonical hash mismatch, while PRESERVING
	// outputs when manifest publication hits a post-rename sync error (uncertain).
	t.Run("p2_4_abandoned_prepared_latest_cut_reclaims_created_and_preserves_uncertain", func(t *testing.T) {
		prepareDeferred := func(t *testing.T, cutCtx context.Context, solid int64) (string, *Runner, *coldBuilderChain, []SegmentRef) {
			t.Helper()
			dir := t.TempDir()
			db := rawdb.NewMemoryDatabase()
			t.Cleanup(func() { db.Close() })
			if err := rawdb.WriteStateAccountLatest(db, coldBuilderOwner(0xB4), []byte("p24-latest")); err != nil {
				t.Fatal(err)
			}
			h := writeColdBuilderCanonicalBlock(t, db, 10)
			head := seedTestMuHashHead(t, db, 10, 100, h)
			ch := &coldBuilderChain{db: db, solidified: solid, canonicalHashes: map[uint64]common.Hash{10: head.BlockHash}}
			r := NewRunner(ch, Config{Dir: dir, Enabled: true, LatestBuildBlocks: 1, HistoryWindow: 1000, BatchBlocks: 1})
			built, deferred, err := r.latestPassWithStatusContext(cutCtx)
			if err != nil || built || !deferred {
				t.Fatalf("prepare deferred latest cut: built=%v deferred=%v err=%v", built, deferred, err)
			}
			r.pendingLatestMu.Lock()
			createdCands := r.pendingLatest.pending.CreatedCandidates()
			created := make([]SegmentRef, 0, len(createdCands))
			for _, cand := range createdCands {
				created = append(created, cand.ref)
			}
			r.pendingLatestMu.Unlock()
			if len(created) == 0 {
				t.Fatal("expected created refs on preparedLatestCut")
			}
			return dir, r, ch, created
		}

		// (a) ClearPendingLatest reclaims created files.
		dirA, runnerA, _, createdA := prepareDeferred(t, ctx, 5)
		runnerA.ClearPendingLatest()
		for _, ref := range createdA {
			if _, statErr := os.Stat(filepath.Join(dirA, ref.Path)); !os.IsNotExist(statErr) {
				t.Fatalf("ClearPendingLatest did not reclaim %q: statErr=%v", ref.Path, statErr)
			}
		}

		// (b) Canonical hash mismatch at publish reclaims created files.
		dirB, runnerB, chB, createdB := prepareDeferred(t, ctx, 5)
		chB.solidified = 10
		chB.canonicalHashes[10] = common.Hash{0xEE} // reorged!
		if _, _, err := runnerB.latestPassWithStatusContext(ctx); err == nil || !strings.Contains(err.Error(), "no longer canonical") {
			t.Fatalf("expected canonical mismatch error, got: %v", err)
		}
		for _, ref := range createdB {
			if _, statErr := os.Stat(filepath.Join(dirB, ref.Path)); !os.IsNotExist(statErr) {
				t.Fatalf("canonical mismatch did not reclaim %q: statErr=%v", ref.Path, statErr)
			}
		}

		// (c) Context cancellation on cutCtx triggers AfterFunc disposal and reclaims created files!
		cutCtx, cancelCut := context.WithCancel(ctx)
		dirCancel, runnerCancel, _, createdCancel := prepareDeferred(t, cutCtx, 5)
		cancelCut()
		deadlineCancel := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadlineCancel) {
			if !runnerCancel.hasPendingLatest() {
				allGone := true
				for _, ref := range createdCancel {
					if _, statErr := os.Stat(filepath.Join(dirCancel, ref.Path)); !os.IsNotExist(statErr) {
						allGone = false
						break
					}
				}
				if allGone {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		if runnerCancel.hasPendingLatest() {
			t.Fatal("context cancellation did not clear pendingLatest")
		}
		for _, ref := range createdCancel {
			if _, statErr := os.Stat(filepath.Join(dirCancel, ref.Path)); !os.IsNotExist(statErr) {
				t.Fatalf("context cancellation did not reclaim %q: statErr=%v", ref.Path, statErr)
			}
		}

		// (d) Real post-rename manifest root-dir sync failure exercises the actual
		// isManifestPostRenameSyncError classifier -> marks publishUncertain=true
		// and ClearPendingLatest PRESERVES all created files!
		dirC, runnerC, chC, createdC := prepareDeferred(t, ctx, 5)
		chC.solidified = 10
		rootCanonC := canonicalSnapshotPath(dirC)
		errPostRenameSync := errors.New("injected post-rename manifest root sync failure")
		prevPostRenameSync := testWriteManifestPostRenameSyncHook
		testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == rootCanonC {
				return errPostRenameSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, _, pubErr := runnerC.latestPassWithStatusContext(ctx)
		testWriteManifestPostRenameSyncHook = prevPostRenameSync
		if !errors.Is(pubErr, errPostRenameSync) || !isManifestPostRenameSyncError(pubErr) {
			t.Fatalf("expected real post-rename sync error classified by isManifestPostRenameSyncError, got: %v", pubErr)
		}
		runnerC.ClearPendingLatest()
		for _, ref := range createdC {
			if _, statErr := os.Stat(filepath.Join(dirC, ref.Path)); statErr != nil {
				t.Fatalf("real post-rename uncertain publish disposal MUST preserve %q: %v", ref.Path, statErr)
			}
		}
	})

	// P2-5: Reset-epoch-aware progress retry rejects stale pre-reset bookkeeping
	// BEFORE writing shared progress stages, and WriteSnapshotInstallProgress /
	// writeEventLogBuildStageUpTo never regress higher stages.
	t.Run("p2_5_reset_epoch_progress_rejection_and_monotonic_stages", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xB5)
		baseDB := rawdb.NewMemoryDatabase()
		defer baseDB.Close()
		if err := rawdb.WriteStateAccountLatest(baseDB, owner, []byte("p25-latest")); err != nil {
			t.Fatal(err)
		}
		hash10 := writeColdBuilderCanonicalBlock(t, baseDB, 10)
		head10 := seedTestMuHashHead(t, baseDB, 10, 100, hash10)

		// Seed an epoch-0 manifest with HistoryBuildTxNum=80, HotPruneTxNum=40!
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x55}).Hex()}
		m0 := NewManifestForChain(1, 80, nil, chain)
		m0.Progress = &Progress{HistoryBuildTxNum: 80, AccessorBuildTxNum: 80, HotPruneTxNum: 40}
		if err := PublishManifest(dir, m0); err != nil {
			t.Fatal(err)
		}

		// Runner commits latest cut at epoch 0, but fails BEFORE writing shared progress stages!
		errStageFail := errors.New("injected shared progress stage write failure")
		var failProgressOnce atomic.Bool
		failProgressOnce.Store(true)
		faultDB := &failConditionalPutKVStore{
			KeyValueStore: baseDB,
			shouldFail: func(key []byte) error {
				if failProgressOnce.Load() && bytes.Contains(key, []byte(rawdb.StageSnapshotLatest)) {
					failProgressOnce.Store(false)
					return errStageFail
				}
				return nil
			},
		}
		ch := &coldBuilderChain{db: faultDB, solidified: 10, canonicalHashes: map[uint64]common.Hash{10: head10.BlockHash}}
		runner := NewRunner(ch, Config{Dir: dir, Enabled: true, LatestBuildBlocks: 1, HistoryWindow: 1000, BatchBlocks: 1})
		if _, _, err := runner.latestPassWithStatusContext(ctx); !errors.Is(err, errStageFail) {
			t.Fatalf("expected Runner attempt 1 to fail on shared progress write, got: %v", err)
		}

		// Simulate reset isolation bumping HistoryStagingResetEpoch to 1 and clearing
		// history/accessor/prune progress in manifest.json (and DB stages cleared)!
		curAfterCommit, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		resetManifest := cloneManifest(curAfterCommit)
		resetManifest.Generation++
		resetManifest.HistoryStagingResetEpoch = 1
		resetManifest.Progress.HistoryBuildTxNum = 0
		resetManifest.Progress.AccessorBuildTxNum = 0
		resetManifest.Progress.HotPruneTxNum = 0
		if err := PublishManifest(dir, resetManifest); err != nil {
			t.Fatal(err)
		}
		_ = rawdb.DeleteStageProgress(baseDB, rawdb.StageSnapshotHistory)
		_ = rawdb.DeleteStageProgress(baseDB, rawdb.StageSnapshotHotPrune)

		// Retry Runner's committed pre-reset cut: MUST detect reset epoch mismatch
		// BEFORE writing shared progress stages and leave StageSnapshotHistory/HotPrune empty!
		built, deferred, err := runner.latestPassWithStatusContext(ctx)
		if err != nil || built || deferred {
			t.Fatalf("expected pre-reset retry to supersede cleanly with (false, false, nil), got built=%v deferred=%v err=%v", built, deferred, err)
		}
		if _, exists, err := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSnapshotHistory); err != nil || exists {
			t.Fatalf("stale pre-reset retry re-inflated StageSnapshotHistory: exists=%v err=%v", exists, err)
		}
		if _, exists, err := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSnapshotHotPrune); err != nil || exists {
			t.Fatalf("stale pre-reset retry re-inflated StageSnapshotHotPrune: exists=%v err=%v", exists, err)
		}

		// Also verify WriteSnapshotInstallProgress is monotonic against higher DB stages!
		monoDB := rawdb.NewMemoryDatabase()
		defer monoDB.Close()
		if err := rawdb.WriteStageProgress(monoDB, rawdb.StageSnapshotHistory, 500); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgress(monoDB, rawdb.StageSnapshotInstall, 500); err != nil {
			t.Fatal(err)
		}
		olderM := NewManifest(1, 100, nil)
		olderM.Progress = &Progress{HistoryBuildTxNum: 100}
		if _, err := WriteSnapshotInstallProgress(monoDB, olderM); err != nil {
			t.Fatalf("WriteSnapshotInstallProgress: %v", err)
		}
		if row, ok, err := rawdb.ReadStageProgressRow(monoDB, rawdb.StageSnapshotHistory); err != nil || !ok || row.BlockNum != 500 {
			t.Fatalf("WriteSnapshotInstallProgress regressed StageSnapshotHistory: row=%+v ok=%v err=%v", row, ok, err)
		}
		if row, ok, err := rawdb.ReadStageProgressRow(monoDB, rawdb.StageSnapshotInstall); err != nil || !ok || row.BlockNum != 500 {
			t.Fatalf("WriteSnapshotInstallProgress regressed StageSnapshotInstall: row=%+v ok=%v err=%v", row, ok, err)
		}
	})

	// P2-6: Identical-byte reuse reports SrcConsumed=false and propagates error
	// when removing srcTmp fails (e.g. non-writable source parent directory).
	t.Run("p2_6_identical_reuse_src_consumed_false_on_remove_failure", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root bypasses read-only directory unlink restrictions")
		}
		dir := t.TempDir()
		rel := "history/reuse-rm-fail.seg"
		payload := []byte("identical-payload-for-remove-fail")
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, rel), payload, 0o644); err != nil {
			t.Fatal(err)
		}
		roDir := filepath.Join(t.TempDir(), "ro")
		if err := os.MkdirAll(roDir, 0o755); err != nil {
			t.Fatal(err)
		}
		srcTmp := filepath.Join(roDir, ".src.tmp")
		if err := os.WriteFile(srcTmp, payload, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(roDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o755) })

		outcome, err := installImmutableSnapshotFile(dir, rel, srcTmp, uint64(len(payload)), checksumBytes(payload), nil)
		if err == nil {
			t.Fatal("expected installImmutableSnapshotFile to fail when removing duplicate srcTmp fails")
		}
		if !outcome.Reused || outcome.SrcConsumed {
			t.Fatalf("expected Reused=true and SrcConsumed=false on remove failure, got %+v", outcome)
		}
		if _, statErr := os.Stat(srcTmp); statErr != nil {
			t.Fatalf("expected srcTmp to still exist when remove failed: %v", statErr)
		}
	})

	// P2-7: protectedManifestPathCache avoids repeated LoadPublishedSnapshotManifests
	// JSON decodes across N fresh installs and invalidates cleanly on publish & prune.
	t.Run("p2_7_protected_manifest_path_cache_avoids_repeated_published_decodes", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xB7)
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x77}).Hex()}
		_, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		refs1 := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "cache-1"))
		m1 := NewManifestForChain(1, 1, refs1, chain)
		m1.PublishedUnix = time.Now().Add(-2 * time.Hour).Unix()
		if err := PublishManifest(dir, m1); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatal(err)
		}
		refs2 := writeStorageRoutingTestSegment(t, dir, 2, 2, storageRoutingTestChange(2, owner, storageRoutingTestSlot(2), "cache-2"))
		m2 := NewManifestForChain(1, 2, refs2, chain)
		m2.Generation = 2
		m2.Retired = append([]SegmentRef(nil), refs1...)
		if err := PublishManifest(dir, m2); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatal(err)
		}

		// Install 10 distinct new files: production manifest reads, published dir scans,
		// AND published manifest decodes should EACH happen AT MOST ONCE, and warm
		// installs (#1..#9) MUST perform ZERO directory resolutions!
		beforeOps := protectedManifestCachePublishedOps.Load()
		beforeProdReads := protectedManifestCacheProdReads.Load()
		beforePubScans := protectedManifestCachePubDirScans.Load()
		var afterWarmDirRes uint64
		for i := 0; i < 10; i++ {
			rel := fmt.Sprintf("history/cache-bench-%d.seg", i)
			data := []byte(fmt.Sprintf("fresh-payload-%d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".fresh-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil); err != nil {
				t.Fatalf("install %d: %v", i, err)
			}
			if i == 0 {
				afterWarmDirRes = protectedManifestCacheDirResolutions.Load()
			}
		}
		delta10 := protectedManifestCachePublishedOps.Load() - beforeOps
		deltaProd10 := protectedManifestCacheProdReads.Load() - beforeProdReads
		deltaScans10 := protectedManifestCachePubDirScans.Load() - beforePubScans
		deltaWarmDirRes := protectedManifestCacheDirResolutions.Load() - afterWarmDirRes
		if delta10 > 1 || deltaProd10 > 1 || deltaScans10 > 1 || deltaWarmDirRes != 0 {
			t.Fatalf("expected <=1 prod read/pub scan/pub decode and 0 warm dir resolutions across 10 installs, got prodReads=%d pubScans=%d pubDecodes=%d warmDirRes=%d",
				deltaProd10, deltaScans10, delta10, deltaWarmDirRes)
		}

		// Prune expired catalog -> invalidates epoch so next install reloads published set ONCE!
		beforePrune := protectedManifestCachePublishedOps.Load()
		if res, err := PrunePublishedSnapshotManifests(dir, 1, time.Hour); err != nil || res.Deleted != 1 {
			t.Fatalf("PrunePublishedSnapshotManifests: res=%+v err=%v", res, err)
		}
		for i := 10; i < 15; i++ {
			rel := fmt.Sprintf("history/cache-bench-%d.seg", i)
			data := []byte(fmt.Sprintf("fresh-payload-%d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".fresh-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil); err != nil {
				t.Fatalf("install post-prune %d: %v", i, err)
			}
		}
		deltaAfterPrune := protectedManifestCachePublishedOps.Load() - beforePrune
		if deltaAfterPrune != 1 {
			t.Fatalf("expected exactly 1 published-manifest reload after prune across 5 installs, got %d", deltaAfterPrune)
		}
	})

	// P3-A: Panic inside evictPathLocked runs already-collected FD closers,
	// PruneToManifest page panic releases all mutexes & closes FDs, and
	// PinHistoryReadView panic releases historyReadLeaseGate without leaking.
	t.Run("p3_a_panic_safety_closers_prune_to_manifest_and_pin_history_read_view", func(t *testing.T) {
		lockBounded := func(t *testing.T, mu *sync.Mutex, label string, stranded *bool) {
			t.Helper()
			done := make(chan struct{})
			go func() {
				mu.Lock()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				*stranded = true
				t.Fatalf("mutex %s stranded after panic", label)
			}
		}

		// (a) Panic mid-evictPathLocked AFTER retiring an open account routing FD
		// MUST still close that FD via defer outside c.mu!
		t.Run("evict_path_panic_runs_collected_closers", func(t *testing.T) {
			stranded := false
			dir := t.TempDir()
			rel := "history/panic-closer-test.route"
			abs := filepath.Join(dir, rel)
			if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(abs, []byte("dummy-route-bytes"), 0o644); err != nil {
				t.Fatal(err)
			}
			f, err := os.Open(abs)
			if err != nil {
				t.Fatal(err)
			}
			cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
			defer func() {
				if !stranded {
					cache.Close()
				}
			}()
			accKey := immutableAccountRoutingKey{path: rel}
			cache.mu.Lock()
			entry := &cachedAccountRouting{
				key:    accKey,
				file:   f,
				parent: cache,
				refs:   0,
			}
			elem := cache.accLRU.PushFront(entry)
			cache.accEntries[accKey] = elem
			cache.accByPath[rel] = map[immutableAccountRoutingKey]struct{}{accKey: {}}
			cache.mu.Unlock()
			// Inject malformed storDirPages element so evictPathLocked panics AFTER
			// collecting the account routing FD closer!
			badKey := immutableAccountPageKey{shard: accKey, index: 0}
			cache.storPageMu.Lock()
			badElem := cache.storDirPages.order.PushFront("not-a-page")
			cache.storDirPages.items[badKey] = badElem
			cache.storPageMu.Unlock()

			panicCh := make(chan any, 1)
			go func() {
				var r any
				defer func() { panicCh <- r }()
				defer func() { r = recover() }()
				_ = beginEvictImmutableReadCachesForPath(dir, rel)
			}()
			var rec any
			select {
			case rec = <-panicCh:
			case <-time.After(2 * time.Second):
				stranded = true
				t.Fatal("beginEvictImmutableReadCachesForPath blocked during panic unwinding (likely stranded mutex)")
			}
			if rec == nil {
				t.Fatal("expected panic in storDirPages.evictPath")
			}
			lockBounded(t, &cache.storPageMu, "storPageMu", &stranded)
			cache.storDirPages.order.Remove(badElem)
			delete(cache.storDirPages.items, badKey)
			cache.storPageMu.Unlock()
			lockBounded(t, &cache.mu, "cache.mu", &stranded)
			cache.mu.Unlock()
			// Verify the open FD collected BEFORE the panic was closed!
			var one [1]byte
			if _, readErr := f.Read(one[:]); readErr == nil || !errors.Is(readErr, os.ErrClosed) {
				_ = f.Close()
				t.Fatalf("expected account routing FD to be closed after panic in evictPathLocked, got readErr=%v", readErr)
			}
		})

		// (b) PruneToManifest panic inside storPageMu releases c.mu & storPageMu and runs closers!
		t.Run("prune_to_manifest_panic_releases_locks_and_closes_fds", func(t *testing.T) {
			stranded := false
			dir := t.TempDir()
			rel := "history/prune-panic-closer.route"
			abs := filepath.Join(dir, rel)
			if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(abs, []byte("dummy-prune-bytes"), 0o644); err != nil {
				t.Fatal(err)
			}
			f, err := os.Open(abs)
			if err != nil {
				t.Fatal(err)
			}
			cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
			defer func() {
				if !stranded {
					cache.Close()
				}
			}()
			accKey := immutableAccountRoutingKey{path: rel}
			cache.mu.Lock()
			entry := &cachedAccountRouting{
				key:    accKey,
				file:   f,
				parent: cache,
				refs:   0,
			}
			elem := cache.accLRU.PushFront(entry)
			cache.accEntries[accKey] = elem
			cache.accByPath[rel] = map[immutableAccountRoutingKey]struct{}{accKey: {}}
			cache.mu.Unlock()
			badKey := immutableAccountPageKey{shard: accKey, index: 0}
			cache.storPageMu.Lock()
			badElem := cache.storDirPages.order.PushFront("not-a-page")
			cache.storDirPages.items[badKey] = badElem
			cache.storPageMu.Unlock()

			// Pass a manifest with a DIFFERENT active storage routing segment so
			// activeStor is non-empty and retainShards iterates storDirPages.order!
			otherStor := SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
				FromTxNum: 1, ToTxNum: 1, Path: "history/other-stor.route", Size: 16,
				Checksum: checksumBytes([]byte("other-stor-route")),
			}
			panicCh := make(chan any, 1)
			go func() {
				var r any
				defer func() { panicCh <- r }()
				defer func() { r = recover() }()
				cache.PruneToManifest(NewManifest(0, 0, []SegmentRef{otherStor}))
			}()
			var rec any
			select {
			case rec = <-panicCh:
			case <-time.After(2 * time.Second):
				stranded = true
				t.Fatal("PruneToManifest blocked during panic unwinding (likely stranded mutex)")
			}
			if rec == nil {
				t.Fatal("expected panic inside PruneToManifest")
			}
			lockBounded(t, &cache.storPageMu, "storPageMu", &stranded)
			cache.storDirPages.order.Remove(badElem)
			delete(cache.storDirPages.items, badKey)
			cache.storPageMu.Unlock()
			lockBounded(t, &cache.mu, "cache.mu", &stranded)
			cache.mu.Unlock()
			var one [1]byte
			if _, readErr := f.Read(one[:]); readErr == nil || !errors.Is(readErr, os.ErrClosed) {
				_ = f.Close()
				t.Fatalf("expected FD to be closed after PruneToManifest panic, got readErr=%v", readErr)
			}
		})

		// (c) PinHistoryReadView panic inside currentManifest MUST release historyReadLeaseGate!
		t.Run("pin_history_read_view_panic_releases_read_lease", func(t *testing.T) {
			t.Setenv("GTRON_SNAPSHOT_MANIFEST_CACHE", "1")
			dir := t.TempDir()
			if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
				t.Fatal(err)
			}
			mgr, err := OpenManager(dir)
			if err != nil {
				t.Fatal(err)
			}
			// Advance on-disk manifest generation so currentManifest() reloads
			// from disk and exercises decodeFn while PinHistoryReadView holds
			// historyReadLeaseGate.TryRLock()!
			mNext := NewManifest(0, 0, nil)
			mNext.Generation = 2
			if err := PublishManifest(dir, mNext); err != nil {
				t.Fatal(err)
			}
			loadedManifestCache.clear()
			loadedManifestCache.mu.Lock()
			prevDecode := loadedManifestCache.decodeFn
			loadedManifestCache.decodeFn = func([]byte) (*Manifest, error) {
				panic("injected decode panic in PinHistoryReadView")
			}
			loadedManifestCache.mu.Unlock()
			defer func() {
				loadedManifestCache.mu.Lock()
				loadedManifestCache.decodeFn = prevDecode
				loadedManifestCache.mu.Unlock()
				loadedManifestCache.clear()
			}()

			var rec any
			func() {
				defer func() { rec = recover() }()
				_, _, _ = mgr.PinHistoryReadView()
			}()
			if rec == nil {
				t.Fatal("expected panic inside PinHistoryReadView")
			}
			// Exclusive tryHistoryRetirement MUST immediately succeed (proving no leaked RLock)!
			release, ok := tryHistoryRetirement()
			if !ok {
				t.Fatal("historyReadLeaseGate RLock leaked after recovered panic in PinHistoryReadView")
			}
			release()
		})
	})
}

type testWriteOnlyKVWriter struct {
	puts int
}

func (w *testWriteOnlyKVWriter) Put(key []byte, value []byte) error {
	w.puts++
	return nil
}

func (w *testWriteOnlyKVWriter) Delete(key []byte) error {
	return nil
}

func TestStorage11_12_Round11_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// P1-1: External-tier dual-symlink aliases (tierA -> extDir, tierB -> extDir)
	// MUST be resolved to physical identity across retired pruning, compaction
	// deletion keep-sets, and ImmutableReadCache eviction/retiring barriers.
	t.Run("p1_1_external_tier_alias_retirement_compaction_and_cache_eviction", func(t *testing.T) {
		dir := t.TempDir()
		extDir := t.TempDir()
		if err := os.Symlink(extDir, filepath.Join(dir, "tierA")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		if err := os.Symlink(extDir, filepath.Join(dir, "tierB")); err != nil {
			t.Fatal(err)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x11}).Hex()}
		_, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}

		// (a) Live active via tierA/active.json, retired via tierB/active.json ->
		// PruneRetiredSegmentFiles MUST preserve the shared physical file!
		owner := coldBuilderOwner(0xD1)
		activeRefA, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "tierA/active.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("shared-external-tier-active")}})
		if err != nil {
			t.Fatal(err)
		}
		activeRefB := activeRefA
		activeRefB.Path = "tierB/active.json"

		pubRefA, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 2, ToTxNum: 2, Path: "tierA/pub.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("shared-external-tier-published")}})
		if err != nil {
			t.Fatal(err)
		}
		pubRefB := pubRefA
		pubRefB.Path = "tierB/pub.json"

		// Publish catalog 1 pinning tierA/pub.json!
		m1 := NewManifestForChain(1, 2, []SegmentRef{activeRefA, pubRefA}, chain)
		if err := PublishManifest(dir, m1); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatal(err)
		}
		// Advance live manifest to generation 2: activeRefA still active, both
		// tierB/active.json and tierB/pub.json in Retired!
		m2 := NewManifestForChain(1, 2, []SegmentRef{activeRefA}, chain)
		m2.Generation = 2
		m2.Retired = []SegmentRef{activeRefB, pubRefB}
		if err := PublishManifest(dir, m2); err != nil {
			t.Fatal(err)
		}

		res, err := PruneRetiredSegmentFiles(dir)
		if err != nil {
			t.Fatalf("PruneRetiredSegmentFiles: %v", err)
		}
		if res.FilesDeleted != 0 {
			t.Fatalf("expected 0 deletions when retired paths alias active/published physical files, got %+v", res)
		}
		if _, err := os.Stat(filepath.Join(extDir, "active.json")); err != nil {
			t.Fatalf("PruneRetiredSegmentFiles unlinked active physical file via alias: %v", err)
		}
		if _, err := os.Stat(filepath.Join(extDir, "pub.json")); err != nil {
			t.Fatalf("PruneRetiredSegmentFiles unlinked published physical file via alias: %v", err)
		}

		// (b) History & EventLog compaction deletion keep-sets MUST ALSO preserve
		// active physical files across external symlink aliases!
		if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{
			{history: activeRefB},
		}, []SegmentRef{activeRefA}, syncSnapshotDir); err != nil {
			t.Fatalf("deleteObsoleteHistoryCompactionFilesWithSync: %v", err)
		}
		if _, err := os.Stat(filepath.Join(extDir, "active.json")); err != nil {
			t.Fatalf("history compaction cleanup unlinked active physical file via alias: %v", err)
		}
		if _, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{activeRefB}, nil, []SegmentRef{activeRefA}, syncSnapshotDir); err != nil {
			t.Fatalf("deleteObsoleteEventLogCompactionFilesWithSync: %v", err)
		}
		if _, err := os.Stat(filepath.Join(extDir, "active.json")); err != nil {
			t.Fatalf("event log compaction cleanup unlinked active physical file via alias: %v", err)
		}

		// (c) Production ImmutableReadCache admission via acquireAccountRouting on
		// tierA/cache.route MUST be evicted, closed, and blocked against concurrent
		// repopulation by beginEvictImmutableReadCachesForPath(dir, "tierB/cache.route")!
		routeBuildDir := t.TempDir()
		routeHistRefs := writeStorageRoutingTestSegment(t, routeBuildDir, 1, 1, &rawdb.StateDomainChange{
			BlockNum: 1, BlockHash: common.Hash{1}, TxNum: 1, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner,
			PrevExists: true, Prev: []byte("acct-prev-alias"),
		})
		routeManifest := NewManifest(1, 1, routeHistRefs)
		if err := PublishManifest(routeBuildDir, routeManifest); err != nil {
			t.Fatal(err)
		}
		builtRouteRef, builtOK, err := BuildAccountHistoryRoutingContext(ctx, routeBuildDir, routeManifest, 64)
		if err != nil || !builtOK {
			t.Fatalf("BuildAccountHistoryRoutingContext: ok=%v err=%v", builtOK, err)
		}
		routeRaw, err := os.ReadFile(filepath.Join(routeBuildDir, builtRouteRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		cacheRelA := "tierA/cache.route"
		cacheRelB := "tierB/cache.route"
		cachePhys := filepath.Join(extDir, "cache.route")
		if err := os.WriteFile(cachePhys, routeRaw, 0o644); err != nil {
			t.Fatal(err)
		}
		routeRefA := builtRouteRef
		routeRefA.Path = cacheRelA

		cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
		defer cache.Close()
		// Production admission + page load via tierA!
		lookup1, err := cache.acquireAccountRouting(ctx, dir, routeRefA)
		if err != nil {
			t.Fatalf("acquireAccountRouting(tierA): %v", err)
		}
		acctRoutingKey := append([]byte{byte(rawdb.StateFlatDomainAccountLatest)}, owner.AccountID().Bytes()...)
		if _, _, found, err := lookup1.lookup(ctx, acctRoutingKey); err != nil || !found {
			_ = lookup1.Close()
			t.Fatalf("production routing lookup via tierA: found=%v err=%v", found, err)
		}
		if err := lookup1.Close(); err != nil {
			t.Fatal(err)
		}
		// Grab the actual cached FD and verify production admission populated accEntries & accDirPages!
		accKey := immutableAccountRoutingKey{
			path:       routeRefA.Path,
			size:       routeRefA.Size,
			lookupRoot: routeRefA.LookupRoot,
			rows:       routeRefA.Rows,
			fromTxNum:  routeRefA.FromTxNum,
			toTxNum:    routeRefA.ToTxNum,
		}
		pageKey := immutableAccountPageKey{shard: accKey, index: 0}
		cache.mu.Lock()
		elem, admitted := cache.accEntries[accKey]
		var cachedFD *os.File
		if admitted {
			cachedFD = elem.Value.(*cachedAccountRouting).file
		}
		cache.mu.Unlock()
		if !admitted || cachedFD == nil {
			t.Fatalf("expected production acquireAccountRouting to admit tierA entry into accEntries")
		}
		if _, ok := getRoutingPageLocked(&cache.accPageMu, cache.accDirPages, pageKey); !ok {
			t.Fatal("expected production routing lookup to populate accDirPages")
		}

		// Evict via physical alias tierB/cache.route!
		finishEvict := beginEvictImmutableReadCachesForPath(dir, cacheRelB)
		defer finishEvict()

		// FD admitted via tierA MUST now be closed and evicted!
		var one [1]byte
		if _, readErr := cachedFD.Read(one[:]); !errors.Is(readErr, os.ErrClosed) {
			t.Fatalf("expected alias eviction via tierB to close tierA cached FD, got readErr=%v", readErr)
		}
		cache.mu.Lock()
		_, stillInCache := cache.accEntries[accKey]
		cache.mu.Unlock()
		if stillInCache {
			t.Fatal("expected alias eviction via tierB to remove tierA from accEntries")
		}
		if _, ok := getRoutingPageLocked(&cache.accPageMu, cache.accDirPages, pageKey); ok {
			t.Fatal("expected alias eviction via tierB to evict tierA routing page")
		}
		// Concurrent production acquireAccountRouting + page-miss lookup via tierA
		// while tierB is retiring MUST NOT repopulate accEntries OR accDirPages!
		lookup2, err := cache.acquireAccountRouting(ctx, dir, routeRefA)
		if err != nil {
			t.Fatalf("acquireAccountRouting(tierA) during retiring: %v", err)
		}
		if _, _, found, err := lookup2.lookup(ctx, acctRoutingKey); err != nil || !found {
			_ = lookup2.Close()
			t.Fatalf("lookup2 during retiring: found=%v err=%v", found, err)
		}
		_ = lookup2.Close()
		cache.mu.Lock()
		_, repopulated := cache.accEntries[accKey]
		cache.mu.Unlock()
		if repopulated {
			t.Fatal("acquireAccountRouting repopulated accEntries while physical alias tierB was retiring")
		}
		if _, ok := getRoutingPageLocked(&cache.accPageMu, cache.accDirPages, pageKey); ok {
			t.Fatal("lookup2 page miss repopulated accDirPages while physical alias tierB was retiring")
		}
		finishEvict()

		// Also exercise the late-insertion guard directly on a reader acquired BEFORE
		// eviction that suffers a real page miss DURING retirement!
		preEvictReader, err := cache.acquireAccountRouting(ctx, dir, routeRefA)
		if err != nil {
			t.Fatalf("pre-evict acquireAccountRouting(tierA): %v", err)
		}
		finishEvict2 := beginEvictImmutableReadCachesForPath(dir, cacheRelB)
		defer finishEvict2()
		if _, ok := getRoutingPageLocked(&cache.accPageMu, cache.accDirPages, pageKey); ok {
			_ = preEvictReader.Close()
			t.Fatal("expected second eviction via tierB to clear accDirPages before pre-evict reader miss")
		}
		if _, _, found, err := preEvictReader.lookup(ctx, acctRoutingKey); err != nil || !found {
			_ = preEvictReader.Close()
			t.Fatalf("pre-evict reader page-miss lookup during retirement: found=%v err=%v", found, err)
		}
		if _, ok := getRoutingPageLocked(&cache.accPageMu, cache.accDirPages, pageKey); ok {
			_ = preEvictReader.Close()
			t.Fatal("late page-miss insertion by pre-evict reader repopulated accDirPages during retirement")
		}
		if err := preEvictReader.Close(); err != nil {
			t.Fatal(err)
		}
	})

	// P1-2: Protected-path lookup merges lexical + physical refs across BOTH
	// production and published manifests, reauthenticates external symlink
	// retargeting, and fails closed if a referenced symlink becomes dangling.
	t.Run("p1_2_protected_index_merges_lexical_and_physical_and_reauthenticates_retarget", func(t *testing.T) {
		dir := t.TempDir()
		extDir1 := t.TempDir()
		extDir2 := t.TempDir()
		if err := os.Symlink(extDir1, filepath.Join(dir, "tierA")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		if err := os.Symlink(extDir1, filepath.Join(dir, "tierB")); err != nil {
			t.Fatal(err)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x12}).Hex()}
		_, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}

		// (a) Production has checksum-less tierA/conflict.json while published has
		// authenticated tierB/conflict.json targeting the same extDir1 physical path.
		// Installing missing tierB/conflict.json MUST still see production's
		// checksum-less ref via physical merge and fail closed!
		owner12 := coldBuilderOwner(0xD2)
		pubConflictRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "tierB/conflict.json",
		}, []LatestEntry{{Key: owner12.AccountID().Bytes(), Value: []byte("r11-p12-shared-payload24")}})
		if err != nil {
			t.Fatal(err)
		}
		payload, err := os.ReadFile(filepath.Join(extDir1, "conflict.json"))
		if err != nil {
			t.Fatal(err)
		}
		mPub := NewManifestForChain(1, 1, []SegmentRef{pubConflictRef}, chain)
		if err := PublishManifest(dir, mPub); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatal(err)
		}
		prodConflictRef := pubConflictRef
		prodConflictRef.Path = "tierA/conflict.json"
		prodConflictRef.Checksum = "" // checksum-less!
		mProd := NewManifestForChain(1, 1, []SegmentRef{prodConflictRef}, chain)
		mProd.Generation = 2
		if err := PublishManifest(dir, mProd); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(extDir1, "conflict.json")); err != nil {
			t.Fatal(err)
		}
		tmpConflict := filepath.Join(dir, ".tmp-conflict")
		if err := os.WriteFile(tmpConflict, payload, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmpConflict)
		if _, err := installImmutableSnapshotFile(dir, "tierB/conflict.json", tmpConflict, uint64(len(payload)), checksumBytes(payload), nil); err == nil || !strings.Contains(err.Error(), "without authenticated manifest checksum") {
			t.Fatalf("expected lexical+physical merge to expose checksum-less production alias, got: %v", err)
		}

		// (b) External symlink retargeting: tierA initially -> extDir1, tierC -> extDir2.
		// Manifest references tierA/retarget.seg. Warm protected cache, then retarget
		// tierA -> extDir2 so tierA/retarget.seg now aliases tierC/retarget.seg!
		// Differing-byte install via tierC/retarget.seg MUST detect retargeting & reject!
		if err := os.Symlink(extDir2, filepath.Join(dir, "tierC")); err != nil {
			t.Fatal(err)
		}
		origBytes := []byte("r11-retarget-original-24")
		if err := os.WriteFile(filepath.Join(extDir1, "retarget.seg"), origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(extDir2, "retarget.seg"), origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		mRet := NewManifestForChain(1, 2, []SegmentRef{{
			Dataset: SegmentDatasetBalanceTrace, Kind: SegmentBalanceTrace,
			FromTxNum: 2, ToTxNum: 2, Path: "tierA/retarget.seg",
			Size: uint64(len(origBytes)), Checksum: checksumBytes(origBytes),
		}}, chain)
		mRet.Generation = 3
		if err := PublishManifest(dir, mRet); err != nil {
			t.Fatal(err)
		}
		// Warm cache with a benign install.
		warmTmp := filepath.Join(dir, ".warm-retarget.tmp")
		if err := os.WriteFile(warmTmp, []byte("warm"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := installImmutableSnapshotFile(dir, "history/warm-retarget.seg", warmTmp, 4, checksumBytes([]byte("warm")), nil); err != nil {
			t.Fatalf("warm install: %v", err)
		}
		// Retarget tierA -> extDir2!
		if err := os.Remove(filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(extDir2, filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		diffBytes := []byte("r11-retarget-evil-diff24")
		diffTmp := filepath.Join(dir, ".diff-retarget.tmp")
		if err := os.WriteFile(diffTmp, diffBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(diffTmp)
		if _, err := installImmutableSnapshotFile(dir, "tierC/retarget.seg", diffTmp, uint64(len(diffBytes)), checksumBytes(diffBytes), nil); err == nil || !strings.Contains(err.Error(), "refusing to overwrite immutable snapshot file") {
			t.Fatalf("expected retargeted external symlink tierA->extDir2 to protect tierC/retarget.seg, got: %v", err)
		}

		// (c) Making referenced external symlink tierA dangling MUST fail closed!
		if err := os.Remove(filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(t.TempDir(), "does-not-exist"), filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		if _, err := installImmutableSnapshotFile(dir, "tierC/retarget.seg", diffTmp, uint64(len(diffBytes)), checksumBytes(diffBytes), nil); err == nil || !strings.Contains(err.Error(), "refusing to overwrite immutable snapshot file") {
			t.Fatalf("expected dangling referenced symlink tierA to fail closed on differing overwrite, got: %v", err)
		}
	})

	// P1-3: Fetch destination lock pins resolved physical path across wait,
	// .part path, and install — retargeting external symlink mid-wait rejects
	// without opening or truncating the new target's .part file.
	t.Run("p1_3_fetch_pinned_physical_destination_rejects_retarget_during_wait", func(t *testing.T) {
		dir := t.TempDir()
		extDir1 := t.TempDir()
		extDir2 := t.TempDir()
		if err := os.Symlink(extDir1, filepath.Join(dir, "tierA")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		payload := []byte("r11-fetch-pinned-payload-bytes")
		partSentinel := []byte("DO-NOT-TOUCH-EXTDIR2-PART")
		ext2Part := snapshotSegmentPartialPath(filepath.Join(extDir2, "seg.bin"), checksumBytes(payload))
		if err := os.WriteFile(ext2Part, partSentinel, 0o644); err != nil {
			t.Fatal(err)
		}

		var httpHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpHits.Add(1)
			_, _ = w.Write(payload)
		}))
		defer srv.Close()

		retargeted := make(chan struct{})
		releaseWait := make(chan struct{})
		releaseWaitOnce := sync.OnceFunc(func() { close(releaseWait) })
		defer releaseWaitOnce()

		canonExt1Seg := canonicalSnapshotPath(filepath.Join(extDir1, "seg.bin"))
		prevHook := testBeforeFetchDestLockWaitHook
		testBeforeFetchDestLockWaitHook = func(lockKey string) {
			if lockKey == canonExt1Seg {
				close(retargeted)
				<-releaseWait
			}
		}
		defer func() { testBeforeFetchDestLockWaitHook = prevHook }()

		ref := SegmentRef{
			Dataset: SegmentDatasetBalanceTrace, Kind: SegmentBalanceTrace,
			FromTxNum: 1, ToTxNum: 1, Path: "tierA/seg.bin",
			Size: uint64(len(payload)), Checksum: checksumBytes(payload),
		}
		errCh := make(chan error, 1)
		go func() {
			_, _, err := fetchSnapshotSegmentWithScope(ctx, srv.Client(), srv.URL+"/tierA/seg.bin", dir, ref, nil)
			errCh <- err
		}()

		select {
		case <-retargeted:
		case err := <-errCh:
			t.Fatalf("fetch returned early before dest-lock wait hook: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for fetch dest-lock wait hook")
		}
		// Retarget tierA -> extDir2 while Fetch A is paused at dest lock wait!
		if err := os.Remove(filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(extDir2, filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		releaseWaitOnce()

		select {
		case err := <-errCh:
			if err == nil || !strings.Contains(err.Error(), "physical target changed") {
				t.Fatalf("expected fetch to reject mid-wait symlink retarget, got: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for fetch to finish")
		}
		if httpHits.Load() != 0 {
			t.Fatalf("fetch issued %d HTTP requests after symlink retarget (want 0)", httpHits.Load())
		}
		gotPart, err := os.ReadFile(ext2Part)
		if err != nil || !bytes.Equal(gotPart, partSentinel) {
			t.Fatalf("fetch touched/truncated extDir2 .part file: got=%q err=%v", gotPart, err)
		}
	})

	// P1-4: OS ctime-aware verifiedStat catches equal-length in-place overwrite
	// with restored mtime, rejects pre-rename srcTmp swap, and never trusts
	// unauthenticated (srcAuth == nil) claimed checksums.
	t.Run("p1_4_verified_stat_ctime_inplace_tamper_and_prerename_swap", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
			t.Fatal(err)
		}
		origBytes := []byte("r11-p14-authentic-payload-bytes!")
		evilBytes := []byte("r11-p14-inplace-tampered-bytes!!")
		if len(origBytes) != len(evilBytes) {
			t.Fatalf("length mismatch: %d vs %d", len(origBytes), len(evilBytes))
		}
		rel := "latest/ctime-test.bt"
		tmpPath := filepath.Join(dir, ".ctime-src.tmp")
		if err := os.WriteFile(tmpPath, origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		sz, cs, srcFP, stable, err := hashImmutableSnapshotFileWithFingerprint(tmpPath)
		if err != nil || !stable || !srcFP.hasChangeTime {
			t.Fatalf("hashImmutableSnapshotFileWithFingerprint: sz=%d cs=%s stable=%v hasCT=%v err=%v", sz, cs, stable, srcFP.hasChangeTime, err)
		}
		if outcome, err := installImmutableSnapshotFileWithAuth(dir, rel, tmpPath, sz, cs, nil, "", &srcFP); err != nil || !outcome.Created {
			t.Fatalf("authenticated install failed: outcome=%+v err=%v", outcome, err)
		}
		ref := SegmentRef{Path: rel, Size: sz, Checksum: cs}

		// Authenticated install populates verifiedStat -> fast-path verify does 0 fallback hashes!
		beforeFast := verifiedStatFallbackHashes.Load()
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{ref}); err != nil {
			t.Fatalf("verifyPhysicalSegmentRefsExist authentic fast-path: %v", err)
		}
		if delta := verifiedStatFallbackHashes.Load() - beforeFast; delta != 0 {
			t.Fatalf("expected 0 fallback hashes on authentic verifiedStat fast-path, got %d", delta)
		}

		// Overwrite IN PLACE (same inode, equal length) AND restore EXACT original mtime!
		absPath := filepath.Join(dir, rel)
		origStat, err := os.Lstat(absPath)
		if err != nil {
			t.Fatal(err)
		}
		// Ensure ctime ticks distinctly across coarse clock filesystems (APFS/ext4).
		time.Sleep(15 * time.Millisecond)
		f, err := os.OpenFile(absPath, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(evilBytes, 0); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(absPath, origStat.ModTime(), origStat.ModTime()); err != nil {
			t.Fatal(err)
		}
		afterStat, err := os.Lstat(absPath)
		if err != nil || !os.SameFile(origStat, afterStat) || !afterStat.ModTime().Equal(origStat.ModTime()) || afterStat.Size() != origStat.Size() {
			t.Fatalf("fixture did not preserve same inode/size/mtime: err=%v", err)
		}
		beforeTamper := verifiedStatFallbackHashes.Load()
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{ref}); !errors.Is(err, errPendingOutputPhysicalCheck) || !strings.Contains(err.Error(), "content mismatch") {
			t.Fatalf("expected ctime-aware verifiedStat to catch in-place tamper with restored mtime, got: %v", err)
		}
		if delta := verifiedStatFallbackHashes.Load() - beforeTamper; delta != 1 {
			t.Fatalf("expected 1 fallback hash after ctime change, got %d", delta)
		}

		// (b) Pre-rename srcTmp swap inside testBeforeImmutableCompanionRenameHook MUST be rejected!
		swapRel := "latest/prerename-swap.bt"
		swapTmp := filepath.Join(dir, ".swap-src.tmp")
		if err := os.WriteFile(swapTmp, origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(swapTmp)
		canonDir := canonicalSnapshotPath(dir)
		prevRename := testBeforeImmutableCompanionRenameHook
		testBeforeImmutableCompanionRenameHook = func(d, r string) {
			if canonicalSnapshotPath(d) == canonDir && r == swapRel {
				_ = os.Remove(swapTmp)
				_ = os.WriteFile(swapTmp, evilBytes, 0o644)
			}
		}
		_, swapErr := installImmutableSnapshotFile(dir, swapRel, swapTmp, uint64(len(origBytes)), checksumBytes(origBytes), nil)
		testBeforeImmutableCompanionRenameHook = prevRename
		if swapErr == nil || !strings.Contains(swapErr.Error(), "changed identity before install") {
			t.Fatalf("expected pre-rename srcTmp swap to fail closed, got: %v", swapErr)
		}
		if _, statErr := os.Stat(filepath.Join(dir, swapRel)); !os.IsNotExist(statErr) {
			t.Fatalf("swapped srcTmp was renamed into destination: statErr=%v", statErr)
		}

		// (c) Unauthenticated (srcAuth == nil) install with wrong claimed checksum MUST NOT
		// poison verifiedStat -> verifyPhysicalSegmentRefsExist hashes and catches mismatch!
		unauthRel := "latest/unauth-claimed.bt"
		unauthTmp := filepath.Join(dir, ".unauth.tmp")
		if err := os.WriteFile(unauthTmp, evilBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		if outcome, err := installImmutableSnapshotFile(dir, unauthRel, unauthTmp, uint64(len(origBytes)), checksumBytes(origBytes), nil); err != nil || !outcome.Created {
			t.Fatalf("unauthenticated install: outcome=%+v err=%v", outcome, err)
		}
		beforeUnauth := verifiedStatFallbackHashes.Load()
		if err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{{
			Path: unauthRel, Size: uint64(len(origBytes)), Checksum: checksumBytes(origBytes),
		}}); !errors.Is(err, errPendingOutputPhysicalCheck) || !strings.Contains(err.Error(), "content mismatch") {
			t.Fatalf("expected unauthenticated install to require hash verification and catch mismatch, got: %v", err)
		}
		if delta := verifiedStatFallbackHashes.Load() - beforeUnauth; delta != 1 {
			t.Fatalf("expected 1 fallback hash for unauthenticated install, got %d", delta)
		}
	})

	// P1-5: Staging publication gate rejects generation regression, dropped/altered
	// chain identity, and uncoordinated drop of recovery-critical Retired state-history
	// entries; cold-binding coverage verification fails closed on missing bound trio;
	// Aggregator.Integrate guards uint64 generation overflow.
	t.Run("p1_5_staging_publication_gate_gen_chain_retired_and_binding_coverage", func(t *testing.T) {
		dir := t.TempDir()
		chainA := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x15}).Hex(), ForkConfigHash: "sha256:" + strings.TrimPrefix((common.Hash{0x16}).Hex(), "0x")}
		chainB := ChainIdentity{ChainID: 2, NetworkID: 2, GenesisHash: (common.Hash{0x17}).Hex(), ForkConfigHash: "sha256:" + strings.TrimPrefix((common.Hash{0x18}).Hex(), "0x")}

		blocks := make([]rawdb.HistoryStagingBlockProof, rawdb.StateHistoryChunkBucketBlocks)
		ranges := make([]*rawdb.StateTxRange, len(blocks))
		for i := range blocks {
			b := uint64(1024 + i)
			hash := common.Hash{byte(i), byte(i >> 8), 0x15}
			blocks[i] = rawdb.HistoryStagingBlockProof{Number: b, Hash: hash, BeginTxNum: b, EndTxNum: b}
			ranges[i] = &rawdb.StateTxRange{BlockNum: b, BlockHash: hash, BeginTxNum: b, EndTxNum: b}
		}
		ch := binaryStateDomainChange(1024, 1024, 1, "r11-p15")
		ch.BlockHash = blocks[0].Hash
		h, idx, acc, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1024, ToTxNum: 2047,
			Path: "history/state-domain-change-1024-2047.seg",
		}, []*rawdb.StateDomainChange{ch}, ranges)
		if err != nil {
			t.Fatal(err)
		}
		retiredCh := binaryStateDomainChange(1, 1, 1, "r11-p15-ret")
		retiredCh.BlockHash = common.Hash{0x99}
		rh, ri, ra, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1,
			Path: "history/state-domain-change-1-1.seg",
		}, []*rawdb.StateDomainChange{retiredCh}, []*rawdb.StateTxRange{{BlockNum: 1, BlockHash: common.Hash{0x99}, BeginTxNum: 1, EndTxNum: 1}})
		if err != nil {
			t.Fatal(err)
		}

		mBase := NewManifestForChain(1024, 2047, []SegmentRef{h, idx, acc}, chainA)
		mBase.Generation = 5
		mBase.Retired = []SegmentRef{rh, ri, ra}
		if err := PublishManifest(dir, mBase); err != nil {
			t.Fatal(err)
		}

		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0x15}, NetworkID: 1,
			SourceID: [32]byte{41}, TargetID: [32]byte{42},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := staging.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
			t.Fatal(err)
		}
		for _, row := range ranges {
			if err := rawdb.WriteStateTxRange(hot, row.BlockNum, row.BlockHash, row.BeginTxNum, row.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		needed := make([]bool, len(blocks))
		for i := range needed {
			needed[i] = true
		}
		spans, err := BuildHistoryStagingColdSpans(ctx, dir, mBase, blocks, needed)
		if err != nil || len(spans) != 1 {
			t.Fatalf("BuildHistoryStagingColdSpans: len=%d err=%v", len(spans), err)
		}
		coldBinding := rawdb.HistoryStagingColdBinding{
			Version: rawdb.HistoryStagingFormatVersion, Bucket: 1, Epoch: 1, BindingEpoch: 1,
			ManifestEpoch: mBase.Generation, Spans: spans,
		}
		if err := staging.CertifyColdRange(ctx, coldBinding, func() error {
			return VerifyHistoryStagingColdBinding(ctx, dir, mBase, coldBinding, blocks)
		}); err != nil {
			t.Fatalf("CertifyColdRange: %v", err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatalf("BindHistoryStagingColdRetention: %v", err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// (i) Generation regression (4 < 5 and 0 < 5) rejected!
		mRegress := cloneManifest(mBase)
		mRegress.Generation = 4
		if err := PublishManifest(dir, mRegress); err == nil || !strings.Contains(err.Error(), "regresses manifest generation") {
			t.Fatalf("expected generation regression 4 < 5 to fail, got: %v", err)
		}
		mZero := cloneManifest(mBase)
		mZero.Generation = 0
		if err := PublishManifest(dir, mZero); err == nil || !strings.Contains(err.Error(), "regresses manifest generation") {
			t.Fatalf("expected generation regression 0 < 5 to fail, got: %v", err)
		}
		// (ii) Dropped or conflicting Chain identity rejected!
		mNoChain := cloneManifest(mBase)
		mNoChain.Generation = 6
		mNoChain.Chain = nil
		if err := PublishManifest(dir, mNoChain); err == nil || !strings.Contains(err.Error(), "drops manifest chain identity") {
			t.Fatalf("expected dropped chain identity to fail, got: %v", err)
		}
		mWrongChain := cloneManifest(mBase)
		mWrongChain.Generation = 6
		mWrongChain.Chain = &chainB
		if err := PublishManifest(dir, mWrongChain); err == nil || !strings.Contains(err.Error(), "conflicting chain identity") {
			t.Fatalf("expected conflicting chain identity to fail, got: %v", err)
		}
		// (iii) Uncoordinated drop of Retired state-history whose files still exist on disk rejected!
		mDropRetired := cloneManifest(mBase)
		mDropRetired.Generation = 6
		mDropRetired.Retired = nil
		if err := PublishManifest(dir, mDropRetired); err == nil || !strings.Contains(err.Error(), "uncoordinated publication that drops retired state-history") {
			t.Fatalf("expected uncoordinated drop of present Retired state-history to fail, got: %v", err)
		}

		// (iv) Cold-binding coverage check: a manifest omitting the certified bound
		// trio MUST fail ReconcileHistoryStagingColdDependencies & keep binding NOT ready!
		dirMissing := t.TempDir()
		mMissing := NewManifestForChain(0, 0, nil, chainA)
		mMissing.Generation = 6
		if err := PublishManifest(dirMissing, mMissing); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dirMissing, staging); err == nil || !strings.Contains(err.Error(), "is absent from active production manifest") {
			t.Fatalf("expected BindHistoryStagingColdRetention on manifest missing certified trio to fail, got: %v", err)
		}
		historyStagingRetention.Delete(historyStagingRetentionKey(dirMissing))

		// (v) Generation overflow guard in Aggregator.Integrate!
		dirOverflow := t.TempDir()
		mMax := NewManifest(0, 0, nil)
		mMax.Generation = ^uint64(0)
		if err := PublishManifest(dirOverflow, mMax); err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dirOverflow).Integrate(0, 0, nil); err == nil || !strings.Contains(err.Error(), "overflow") {
			t.Fatalf("expected Aggregator.Integrate on Generation==MaxUint64 to reject overflow, got: %v", err)
		}
	})

	// P2-1: Identical-byte subsequent adoption bumps outputOwnershipEpoch so
	// abandoned peer cleanup preserves the file for the adopter, AND public
	// Aggregator.Integrate verifies physical presence & checksums of built refs.
	t.Run("p2_1_identical_byte_subsequent_adoption_and_public_integrate_physical_check", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "trace"), 0o755); err != nil {
			t.Fatal(err)
		}
		rel := "trace/balance-trace-1-1.seg"
		payload := []byte("r11-p21-identical-adopted-bytes!")
		cs := checksumBytes(payload)

		// Writer A creates the file, captures candidates, releases scope A.
		scopeA := newPendingOutputScope(dir)
		tmpA := filepath.Join(dir, ".p21-a.tmp")
		if err := os.WriteFile(tmpA, payload, 0o644); err != nil {
			scopeA.Release()
			t.Fatal(err)
		}
		if outcome, err := installImmutableSnapshotFile(dir, rel, tmpA, uint64(len(payload)), cs, scopeA); err != nil || !outcome.Created {
			scopeA.Release()
			t.Fatalf("install A: outcome=%+v err=%v", outcome, err)
		}
		candA := scopeA.CreatedCandidates()
		scopeA.Release()

		// Writer B installs identical bytes (reuses rel!) and releases scope B.
		scopeB := newPendingOutputScope(dir)
		tmpB := filepath.Join(dir, ".p21-b.tmp")
		if err := os.WriteFile(tmpB, payload, 0o644); err != nil {
			scopeB.Release()
			t.Fatal(err)
		}
		if outcome, err := installImmutableSnapshotFile(dir, rel, tmpB, uint64(len(payload)), cs, scopeB); err != nil || !outcome.Reused {
			scopeB.Release()
			t.Fatalf("install B (reuse): outcome=%+v err=%v", outcome, err)
		}
		scopeB.Release()

		// Writer A's delayed abandonment cleanup MUST preserve rel because Writer B adopted it!
		reclaimUnreferencedBuiltOutputs(dir, nil, candA...)
		got, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("Writer A abandoned cleanup deleted/corrupted file adopted by Writer B: got=%q err=%v", got, err)
		}

		// Public Aggregator.Integrate with present authentic ref SUCCEEDS!
		ref := SegmentRef{
			Dataset: SegmentDatasetBalanceTrace, Kind: SegmentBalanceTrace,
			FromTxNum: 1, ToTxNum: 1, Path: rel,
			Size: uint64(len(payload)), Checksum: cs,
		}
		if _, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{ref}); err != nil {
			t.Fatalf("public Aggregator.Integrate with adopted file failed: %v", err)
		}

		// Public Aggregator.Integrate with a missing built file MUST FAIL CLOSED with errPendingOutputPhysicalCheck!
		missingRef := SegmentRef{
			Dataset: SegmentDatasetBalanceTrace, Kind: SegmentBalanceTrace,
			FromTxNum: 2, ToTxNum: 2, Path: "trace/balance-trace-2-2.seg",
			Size: uint64(len(payload)), Checksum: cs,
		}
		if _, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{missingRef}); !errors.Is(err, errPendingOutputPhysicalCheck) {
			t.Fatalf("expected public Aggregator.Integrate with missing file to fail with errPendingOutputPhysicalCheck, got: %v", err)
		}
	})

	// P2-2: Busy PinHistoryReadView queues abandoned built outputs instead of
	// leaking them forever, and PruneRetiredSegmentFiles drains the queue even
	// when manifest.Retired is empty.
	t.Run("p2_2_busy_pin_history_read_view_queues_abandoned_cleanup_and_prune_drains", func(t *testing.T) {
		dirA := t.TempDir()
		dbA := rawdb.NewMemoryDatabase()
		defer dbA.Close()
		if err := rawdb.WriteStateAccountLatest(dbA, coldBuilderOwner(0xC2), []byte("r11-p22-abandoned")); err != nil {
			t.Fatal(err)
		}
		h10 := writeColdBuilderCanonicalBlock(t, dbA, 10)
		head10 := seedTestMuHashHead(t, dbA, 10, 100, h10)
		chA := &coldBuilderChain{db: dbA, solidified: 5, canonicalHashes: map[uint64]common.Hash{10: head10.BlockHash}}
		runnerA := NewRunner(chA, Config{Dir: dirA, Enabled: true, LatestBuildBlocks: 1, HistoryWindow: 1000, BatchBlocks: 1})
		if built, deferred, err := runnerA.latestPassWithStatusContext(ctx); err != nil || built || !deferred {
			t.Fatalf("prepare deferred cut A: built=%v deferred=%v err=%v", built, deferred, err)
		}
		runnerA.pendingLatestMu.Lock()
		createdA := runnerA.pendingLatest.pending.CreatedCandidates()
		runnerA.pendingLatestMu.Unlock()
		if len(createdA) == 0 {
			t.Fatal("expected createdA to be non-empty")
		}
		// Seed empty manifest on dirA (0 Retired entries!).
		if err := PublishManifest(dirA, NewManifest(0, 0, nil)); err != nil {
			t.Fatal(err)
		}

		// Pin unrelated dirB so historyReadLeaseGate is busy during ClearPendingLatest!
		dirB := t.TempDir()
		if err := PublishManifest(dirB, NewManifest(0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		mgrB, err := OpenManager(dirB)
		if err != nil {
			t.Fatal(err)
		}
		_, releaseLeaseB, err := mgrB.PinHistoryReadView()
		if err != nil {
			t.Fatal(err)
		}

		runnerA.ClearPendingLatest()
		if qCount := pendingAbandonedBuiltOutputCount(dirA); qCount != len(createdA) {
			releaseLeaseB()
			t.Fatalf("expected %d queued abandoned outputs while read lease held, got %d", len(createdA), qCount)
		}
		// Files still exist while lease is held.
		for _, c := range createdA {
			if _, statErr := os.Stat(filepath.Join(dirA, c.ref.Path)); statErr != nil {
				releaseLeaseB()
				t.Fatalf("expected busy-queued file %q to still exist before lease release: %v", c.ref.Path, statErr)
			}
		}

		// Release read lease and invoke PruneRetiredSegmentFiles(dirA) (0 Retired entries!) ->
		// MUST drain abandoned queue and unlink all abandoned files!
		releaseLeaseB()
		if _, err := PruneRetiredSegmentFiles(dirA); err != nil {
			t.Fatalf("PruneRetiredSegmentFiles(dirA): %v", err)
		}
		if qCount := pendingAbandonedBuiltOutputCount(dirA); qCount != 0 {
			t.Fatalf("expected abandoned queue to drain to 0 after PruneRetiredSegmentFiles, got %d", qCount)
		}
		for _, c := range createdA {
			if _, statErr := os.Stat(filepath.Join(dirA, c.ref.Path)); !os.IsNotExist(statErr) {
				t.Fatalf("abandoned file %q was not reclaimed after prune drain: statErr=%v", c.ref.Path, statErr)
			}
		}
	})

	// P2-3: Stage publication holds manifestProgressStageWriteMu -> manifestPublicationMu
	// across manifest authentication + DB writes (blocking concurrent PublishManifest),
	// AND latestBuildStageSeed verifies an active covering manifest exists.
	t.Run("p2_3_stage_write_serialized_against_manifest_replacement_and_seed_manifest_check", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		owner := coldBuilderOwner(0xC3)
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("r11-p23-seed")); err != nil {
			t.Fatal(err)
		}
		hash10 := writeColdBuilderCanonicalBlock(t, db, 10)
		_ = seedTestMuHashHead(t, db, 10, 100, hash10)
		if err := rawdb.WriteStateTxRange(db, 10, hash10, 1, 100); err != nil {
			t.Fatal(err)
		}
		if err := writeSnapshotBuildStage(db, rawdb.StageSnapshotLatestBuild, 10, hash10); err != nil {
			t.Fatal(err)
		}

		ch := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: map[uint64]common.Hash{10: hash10}}
		runner := NewRunner(ch, Config{Dir: dir, Enabled: true, LatestBuildBlocks: 1, HistoryWindow: 1000, BatchBlocks: 1})

		// (a) No manifest on disk -> latestBuildStageSeed MUST return ok=false!
		if _, ok, hadStage, err := runner.latestBuildStageSeed(); err != nil || ok || !hadStage {
			t.Fatalf("expected latestBuildStageSeed without manifest to return ok=false hadStage=true, got ok=%v hadStage=%v err=%v", ok, hadStage, err)
		}
		// Uncovering manifest (LatestStateTxNum=50 < 100) -> STILL ok=false!
		db50 := rawdb.NewMemoryDatabase()
		defer db50.Close()
		if err := rawdb.WriteStateAccountLatest(db50, owner, []byte("r11-p23-seed-50")); err != nil {
			t.Fatal(err)
		}
		hash5 := writeColdBuilderCanonicalBlock(t, db50, 5)
		_ = seedTestMuHashHead(t, db50, 5, 50, hash5)
		if _, err := NewAggregator(dir).BuildLatestContext(ctx, db50, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 50}); err != nil {
			t.Fatalf("BuildLatestContext(50): %v", err)
		}
		if _, ok, hadStage, err := runner.latestBuildStageSeed(); err != nil || ok || !hadStage {
			t.Fatalf("expected latestBuildStageSeed with LatestStateTxNum=50 < 100 to return ok=false, got ok=%v hadStage=%v err=%v", ok, hadStage, err)
		}
		// Covering manifest (LatestStateTxNum=100 >= 100) -> ok=true, block=10!
		if _, err := NewAggregator(dir).BuildLatestContext(ctx, db, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 100}); err != nil {
			t.Fatalf("BuildLatestContext(100): %v", err)
		}
		if blk, ok, hadStage, err := runner.latestBuildStageSeed(); err != nil || !ok || !hadStage || blk != 10 {
			t.Fatalf("expected latestBuildStageSeed with covering manifest to return block=10 ok=true, got blk=%d ok=%v hadStage=%v err=%v", blk, ok, hadStage, err)
		}

		// (b) During publishPreparedLatest DB stage write, manifestPublicationMu MUST
		// remain locked so concurrent PublishManifest cannot interleave!
		dirSer := t.TempDir()
		baseDB := rawdb.NewMemoryDatabase()
		defer baseDB.Close()
		if err := rawdb.WriteStateAccountLatest(baseDB, owner, []byte("r11-p23-serialize")); err != nil {
			t.Fatal(err)
		}
		hash20 := writeColdBuilderCanonicalBlock(t, baseDB, 20)
		head20 := seedTestMuHashHead(t, baseDB, 20, 200, hash20)

		var sawPubLockHeld atomic.Bool
		var checkedOnce atomic.Bool
		obsDB := &failConditionalPutKVStore{
			KeyValueStore: baseDB,
			shouldFail: func(key []byte) error {
				if bytes.Contains(key, []byte(rawdb.StageSnapshotLatestBuild)) && checkedOnce.CompareAndSwap(false, true) {
					if manifestPublicationMu.TryLock() {
						manifestPublicationMu.Unlock()
					} else {
						sawPubLockHeld.Store(true)
					}
				}
				return nil
			},
		}
		chSer := &coldBuilderChain{db: obsDB, solidified: 20, canonicalHashes: map[uint64]common.Hash{20: head20.BlockHash}}
		runnerSer := NewRunner(chSer, Config{Dir: dirSer, Enabled: true, LatestBuildBlocks: 1, HistoryWindow: 1000, BatchBlocks: 1})
		if built, deferred, err := runnerSer.latestPassWithStatusContext(ctx); err != nil || !built || deferred {
			t.Fatalf("publishPreparedLatest serialization pass: built=%v deferred=%v err=%v", built, deferred, err)
		}
		if !checkedOnce.Load() || !sawPubLockHeld.Load() {
			t.Fatalf("expected manifestPublicationMu to be held across StageSnapshotLatestBuild DB write: checked=%v held=%v",
				checkedOnce.Load(), sawPubLockHeld.Load())
		}
	})

	// P2-4: WriteSnapshotInstallProgress authenticates DB staging reset epoch,
	// reconcileSnapshotBuildStageBlock legitimately repairs invalid higher rows
	// down to the live manifest boundary (and skips on reset epoch advance),
	// write-only DBs fail closed, and IsolateHistoryStagingResetColdTail preserves
	// concurrent additive latest refs & never strands manifestProgressStageWriteMu.
	t.Run("p2_4_reset_epoch_install_progress_reconcile_recovery_and_write_only_rejection", func(t *testing.T) {
		// (a) Staged Pebble DB with completed reset (NewEpoch=2) rejects pre-reset
		// WriteSnapshotInstallProgress(epoch=0) and accepts epoch=2!
		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		identity := rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0x24}, NetworkID: 1,
			SourceID: [32]byte{51}, TargetID: [32]byte{52},
		}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := staging.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
			t.Fatal(err)
		}
		intent := rawdb.HistoryStagingResetIntent{
			Version: rawdb.HistoryStagingFormatVersion, OldEpoch: 1, NewEpoch: 2,
			TargetHeight: 1024, TargetHash: common.Hash{0x25}, BlockDigest: [32]byte{0x26},
		}
		if err := staging.BeginResetIntent(ctx, intent); err != nil {
			t.Fatal(err)
		}
		if err := staging.WriteReplaySourceRoutes(ctx, 2, 0, 1, 1024); err != nil {
			t.Fatal(err)
		}
		intent.ReadyThrough, intent.Complete = 1024, true
		if err := staging.CompleteResetIntent(ctx, intent, func() error { return nil }); err != nil {
			t.Fatal(err)
		}

		preResetM := NewManifest(1, 500, nil)
		preResetM.HistoryStagingResetEpoch = 0
		preResetM.Progress = &Progress{HistoryBuildTxNum: 500}
		if _, err := WriteSnapshotInstallProgress(hot, preResetM); err == nil || !strings.Contains(err.Error(), "pre-reset manifest epoch") {
			t.Fatalf("expected WriteSnapshotInstallProgress to reject pre-reset epoch 0 < 2, got: %v", err)
		}
		if _, exists, err := rawdb.ReadStageProgressRow(hot, rawdb.StageSnapshotHistory); err != nil || exists {
			t.Fatalf("rejected WriteSnapshotInstallProgress mutated StageSnapshotHistory: exists=%v err=%v", exists, err)
		}
		postResetM := NewManifest(1, 500, nil)
		postResetM.HistoryStagingResetEpoch = 2
		postResetM.Progress = &Progress{HistoryBuildTxNum: 500}
		if _, err := WriteSnapshotInstallProgress(hot, postResetM); err != nil {
			t.Fatalf("expected WriteSnapshotInstallProgress with matching epoch 2 to succeed, got: %v", err)
		}

		// (b) reconcileSnapshotBuildStageBlock repairs invalid higher DB row (20) down
		// to authenticated live manifest boundary (15), AND skips if live manifest
		// moved to a higher reset epoch!
		recDir := t.TempDir()
		recDB := rawdb.NewMemoryDatabase()
		defer recDB.Close()
		hash15 := writeColdBuilderCanonicalBlock(t, recDB, 15)
		hash20 := writeColdBuilderCanonicalBlock(t, recDB, 20)
		if err := rawdb.WriteStateTxRange(recDB, 15, hash15, 1, 150); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateTxRange(recDB, 20, hash20, 151, 200); err != nil {
			t.Fatal(err)
		}
		// Write invalid higher StageSnapshotBuild=20 while manifest only covers tx 1..150!
		if err := writeSnapshotBuildStage(recDB, rawdb.StageSnapshotBuild, 20, hash20); err != nil {
			t.Fatal(err)
		}
		recCh := binaryStateDomainChange(15, 150, 1, "r11-rec-15")
		recCh.BlockHash = hash15
		recH, recI, recA, err := writeStateDomainChangeBinaryFilesWithAccessor(recDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 1, ToTxNum: 150, Path: "history/state-domain-change-1-150.seg",
		}, []*rawdb.StateDomainChange{recCh}, []*rawdb.StateTxRange{{BlockNum: 15, BlockHash: hash15, BeginTxNum: 1, EndTxNum: 150}})
		if err != nil {
			t.Fatal(err)
		}
		recM := NewManifest(1, 150, []SegmentRef{recH, recI, recA})
		if err := PublishManifest(recDir, recM); err != nil {
			t.Fatal(err)
		}
		recChain := &coldBuilderChain{
			db:              recDB,
			solidified:      20,
			canonicalHashes: map[uint64]common.Hash{15: hash15, 20: hash20},
		}
		recRunner := NewRunner(recChain, Config{
			Dir:            recDir,
			Enabled:        true,
			HistoryDataset: SegmentDatasetStateDomainChange,
		})
		domainCfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		if !ok {
			t.Fatal("missing state-domain-change domain cfg")
		}
		gotBlk, gotOK, err := recRunner.reconcileSnapshotBuildStageBlock(domainCfg, recDB, recDB, recM, 150, 20)
		if err != nil || !gotOK || gotBlk != 15 {
			t.Fatalf("expected reconcileSnapshotBuildStageBlock to repair invalid higher row 20 -> 15, got blk=%d ok=%v err=%v", gotBlk, gotOK, err)
		}
		repairedRow, exists, err := rawdb.ReadStageProgressRow(recDB, rawdb.StageSnapshotBuild)
		if err != nil || !exists || repairedRow.BlockNum != 15 || repairedRow.BlockHash != hash15 {
			t.Fatalf("StageSnapshotBuild was NOT actually repaired down to 15 in DB: row=%+v exists=%v err=%v", repairedRow, exists, err)
		}

		// Now advance on-disk manifest reset epoch above pinned recM (1 > 0) and put
		// an invalid row at 20 again -> reconcile with stale pinned recM MUST skip!
		if err := writeSnapshotBuildStage(recDB, rawdb.StageSnapshotBuild, 20, hash20); err != nil {
			t.Fatal(err)
		}
		recMReset := cloneManifest(recM)
		recMReset.Generation++
		recMReset.HistoryStagingResetEpoch = 1
		if err := PublishManifest(recDir, recMReset); err != nil {
			t.Fatal(err)
		}
		if blkSkip, okSkip, err := recRunner.reconcileSnapshotBuildStageBlock(domainCfg, recDB, recDB, recM, 150, 20); err != nil || okSkip || blkSkip != 0 {
			t.Fatalf("expected stale pre-reset reconcile to skip, got blk=%d ok=%v err=%v", blkSkip, okSkip, err)
		}
		stillRow, exists, err := rawdb.ReadStageProgressRow(recDB, rawdb.StageSnapshotBuild)
		if err != nil || !exists || stillRow.BlockNum != 20 {
			t.Fatalf("stale pre-reset reconcile modified DB row: row=%+v exists=%v err=%v", stillRow, exists, err)
		}

		// (c) Write-only ethdb.KeyValueWriter MUST fail closed across all monotonic stage writers!
		wo := &testWriteOnlyKVWriter{}
		if err := WriteManifestProgressStages(wo, &Progress{HistoryBuildTxNum: 10}); err == nil || !strings.Contains(err.Error(), "readable database") {
			t.Fatalf("expected WriteManifestProgressStages to reject write-only DB, got: %v", err)
		}
		if _, err := WriteSnapshotInstallProgress(wo, postResetM); err == nil || !strings.Contains(err.Error(), "readable database") {
			t.Fatalf("expected WriteSnapshotInstallProgress to reject write-only DB, got: %v", err)
		}
		if err := writeSnapshotBuildStageMonotonic(wo, rawdb.StageSnapshotBuild, 10, hash15); err == nil || !strings.Contains(err.Error(), "readable database") {
			t.Fatalf("expected writeSnapshotBuildStageMonotonic to reject write-only DB, got: %v", err)
		}
		evM := NewManifest(0, 0, []SegmentRef{{
			Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
			FromTxNum: 1, ToTxNum: 10, Path: "log/event-log-1-10.seg",
		}})
		if err := writeEventLogBuildStageMonotonic(wo, evM); err == nil || !strings.Contains(err.Error(), "readable database") {
			t.Fatalf("expected writeEventLogBuildStageMonotonic to reject write-only DB, got: %v", err)
		}
		if wo.puts != 0 {
			t.Fatalf("write-only DB received %d Put calls despite rejection (want 0)", wo.puts)
		}

		// (d) Real IsolateHistoryStagingResetColdTail releases manifestProgressStageWriteMu
		// cleanly on a recovered panic during syncDir!
		isoDir := t.TempDir()
		isoChain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x24}).Hex()}
		isoCh := binaryStateDomainChange(1, 1, 1, "r11-iso")
		isoCh.BlockHash = common.Hash{1}
		ih, ii, ia, err := writeStateDomainChangeBinaryFilesWithAccessor(isoDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1,
			Path: "history/state-domain-change-1-1.seg",
		}, []*rawdb.StateDomainChange{isoCh}, []*rawdb.StateTxRange{{BlockNum: 1, BlockHash: common.Hash{1}, BeginTxNum: 1, EndTxNum: 1}})
		if err != nil {
			t.Fatal(err)
		}
		mIso := NewManifestForChain(1, 1, []SegmentRef{ih, ii, ia}, isoChain)
		if err := PublishManifest(isoDir, mIso); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(isoDir, staging); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(isoDir)) })
		var isoRec any
		func() {
			defer func() { isoRec = recover() }()
			_ = isolateHistoryStagingResetColdTailWithSync(ctx, isoDir, staging, isoChain, func(string) error {
				panic("injected sync panic in isolateHistoryStagingResetColdTailWithSync")
			})
		}()
		if isoRec == nil {
			t.Fatal("expected panic inside isolateHistoryStagingResetColdTailWithSync")
		}
		// manifestProgressStageWriteMu MUST NOT be stranded!
		if !manifestProgressStageWriteMu.TryLock() {
			t.Fatal("manifestProgressStageWriteMu stranded after recovered panic in isolateHistoryStagingResetColdTailWithSync")
		}
		manifestProgressStageWriteMu.Unlock()
	})

	// P2-5: Recovered forward adoption, recovered rollback, and MigrateHistoryV7
	// already-current retries MUST reconfirm snapshot root directory durability
	// before advancing journal status or reporting success.
	t.Run("p2_5_adoption_recovery_and_v7_already_current_root_sync", func(t *testing.T) {
		dir, opts := accessorAdoptionFixture(t, false)
		opts.Apply = true
		dirCanon := canonicalSnapshotPath(dir)
		errPostRename := errors.New("injected adoption post-rename root sync error")

		// (a) Forward adoption fails AFTER manifest rename (journal stays "prepared").
		prevPostRename := testWriteManifestPostRenameSyncHook
		testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == dirCanon {
				return errPostRename
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err := AdoptHistoryAccessorsV11Context(ctx, dir, opts)
		testWriteManifestPostRenameSyncHook = prevPostRename
		if !errors.Is(err, errPostRename) {
			t.Fatalf("expected forward adoption post-rename sync failure, got: %v", err)
		}
		readJournalStatus := func(t *testing.T) string {
			t.Helper()
			raw, readErr := os.ReadFile(filepath.Join(opts.ReceiptDir, "journal.json"))
			if readErr != nil {
				t.Fatalf("read adoption journal: %v", readErr)
			}
			var j accessorAdoptionJournal
			if unmErr := json.Unmarshal(raw, &j); unmErr != nil {
				t.Fatalf("decode adoption journal: %v (raw=%s)", unmErr, raw)
			}
			return j.Status
		}
		if st := readJournalStatus(t); st != "prepared" {
			t.Fatalf("expected journal status to stay prepared after post-rename failure, got %q", st)
		}
		// Retry forward adoption while root sync STILL fails -> MUST fail closed and keep "prepared"!
		errRecoveryRoot := errors.New("injected recovered adoption root sync failure")
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == dirCanon {
				return errRecoveryRoot
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = AdoptHistoryAccessorsV11Context(ctx, dir, opts)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errRecoveryRoot) {
			t.Fatalf("expected recovered forward adoption to fail closed on root sync error, got: %v", err)
		}
		if st := readJournalStatus(t); st != "prepared" {
			t.Fatalf("recovered forward adoption advanced journal despite root sync failure: status=%q", st)
		}
		// Restore root sync -> forward adoption recovery SUCCEEDS and advances to "published"!
		repFwd, err := AdoptHistoryAccessorsV11Context(ctx, dir, opts)
		if err != nil || !repFwd.AlreadyApplied {
			t.Fatalf("expected recovered forward adoption to succeed once root sync restored: rep=%+v err=%v", repFwd, err)
		}
		if st := readJournalStatus(t); st != "published" {
			t.Fatalf("expected journal to advance to published after recovery, got %q", st)
		}

		// (b) Rollback fails AFTER manifest rename (journal stays "published").
		rbOpts := HistoryAccessorAdoptionOptions{ReceiptDir: opts.ReceiptDir, Apply: true, Rollback: true}
		testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == dirCanon {
				return errPostRename
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = AdoptHistoryAccessorsV11Context(ctx, dir, rbOpts)
		testWriteManifestPostRenameSyncHook = prevPostRename
		if !errors.Is(err, errPostRename) {
			t.Fatalf("expected rollback post-rename sync failure, got: %v", err)
		}
		// Retry rollback while root sync STILL fails -> MUST fail closed and keep "published"!
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == dirCanon {
				return errRecoveryRoot
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = AdoptHistoryAccessorsV11Context(ctx, dir, rbOpts)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errRecoveryRoot) {
			t.Fatalf("expected recovered rollback to fail closed on root sync error, got: %v", err)
		}
		if st := readJournalStatus(t); st != "published" {
			t.Fatalf("recovered rollback advanced journal despite root sync failure: status=%q", st)
		}
		// Restore root sync -> rollback recovery SUCCEEDS and advances to "rolled-back"!
		repRB, err := AdoptHistoryAccessorsV11Context(ctx, dir, rbOpts)
		if err != nil || !repRB.RolledBack || !repRB.AlreadyApplied {
			t.Fatalf("expected recovered rollback to succeed once root sync restored: rep=%+v err=%v", repRB, err)
		}
		if st := readJournalStatus(t); st != "rolled-back" {
			t.Fatalf("expected journal to advance to rolled-back after recovery, got %q", st)
		}

		// (c) MigrateHistoryV7 already-current retry MUST reconfirm root dir sync!
		v7Dir := t.TempDir()
		first := writeCompactionStateDomainChangeSegment(t, v7Dir, 1, 1, binaryStateDomainChange(1, 1, 1, "r11-v7-root"))
		if err := PublishManifest(v7Dir, NewManifest(1, 1, first)); err != nil {
			t.Fatal(err)
		}
		if _, err := MigrateHistoryV7(v7Dir, HistoryV7MigrationOptions{Context: ctx}); err != nil {
			t.Fatalf("initial MigrateHistoryV7: %v", err)
		}
		v7Canon := canonicalSnapshotPath(v7Dir)
		errV7Root := errors.New("injected V7 already-current root sync error")
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == v7Canon {
				return errV7Root
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = MigrateHistoryV7(v7Dir, HistoryV7MigrationOptions{Context: ctx})
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errV7Root) {
			t.Fatalf("expected already-current MigrateHistoryV7 to fail closed on root sync error, got: %v", err)
		}
		resV7, err := MigrateHistoryV7(v7Dir, HistoryV7MigrationOptions{Context: ctx})
		if err != nil || resV7.AlreadyCurrent != 1 || resV7.MigratedTrios != 0 {
			t.Fatalf("expected already-current MigrateHistoryV7 to succeed after sync restored: res=%+v err=%v", resV7, err)
		}
	})

	// P2-6: Bounded verifiedStat LRU has NO whole-map wipe thrash cliff on cap+1
	// sequential verification, AND protected manifest cache stays O(1) even with
	// GTRON_SNAPSHOT_MANIFEST_CACHE=0.
	t.Run("p2_6_verified_stat_lru_no_thrash_cliff_and_o1_protected_cache", func(t *testing.T) {
		// (a) cap+1 sequential verification hashes ONLY the 1 evicted file (NOT all 65!).
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		prevCap := maxVerifiedStatPathsPerDir
		maxVerifiedStatPathsPerDir = 64
		defer func() { maxVerifiedStatPathsPerDir = prevCap }()

		refs := make([]SegmentRef, 65)
		for i := range refs {
			rel := fmt.Sprintf("history/lru-cap-%03d.seg", i)
			data := []byte(fmt.Sprintf("lru-payload-%03d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".lru-%03d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			sz, cs, fp, stable, err := hashImmutableSnapshotFileWithFingerprint(tmp)
			if err != nil || !stable {
				t.Fatalf("hash tmp %d: stable=%v err=%v", i, stable, err)
			}
			if _, err := installImmutableSnapshotFileWithAuth(dir, rel, tmp, sz, cs, nil, "", &fp); err != nil {
				t.Fatalf("install %d: %v", i, err)
			}
			refs[i] = SegmentRef{Path: rel, Size: sz, Checksum: cs}
		}
		beforeHashes := verifiedStatFallbackHashes.Load()
		if err := verifyPhysicalSegmentRefsExist(dir, refs); err != nil {
			t.Fatalf("verifyPhysicalSegmentRefsExist(65): %v", err)
		}
		hashDelta := verifiedStatFallbackHashes.Load() - beforeHashes
		if hashDelta != 1 {
			t.Fatalf("expected exactly 1 fallback hash for cap+1 sequential scan (no LRU thrash cliff), got %d", hashDelta)
		}

		// (b) O(1) protected manifest cache even with GTRON_SNAPSHOT_MANIFEST_CACHE=0!
		t.Setenv("GTRON_SNAPSHOT_MANIFEST_CACHE", "0")
		cacheDir := t.TempDir()
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0x26}).Hex()}
		_, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		owner := coldBuilderOwner(0xC6)
		segRefs := writeStorageRoutingTestSegment(t, cacheDir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "o1-disabled-cache"))
		if err := PublishManifest(cacheDir, NewManifestForChain(1, 1, segRefs, chain)); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(cacheDir, privKey); err != nil {
			t.Fatal(err)
		}

		beforeProd := protectedManifestCacheProdReads.Load()
		beforeScans := protectedManifestCachePubDirScans.Load()
		beforePubOps := protectedManifestCachePublishedOps.Load()
		var afterWarmDirRes uint64
		for i := 0; i < 10; i++ {
			rel := fmt.Sprintf("history/o1-uncached-%d.seg", i)
			data := []byte(fmt.Sprintf("o1-data-%d", i))
			tmp := filepath.Join(cacheDir, fmt.Sprintf(".o1-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := installImmutableSnapshotFile(cacheDir, rel, tmp, uint64(len(data)), checksumBytes(data), nil); err != nil {
				t.Fatalf("install %d: %v", i, err)
			}
			if i == 0 {
				afterWarmDirRes = protectedManifestCacheDirResolutions.Load()
			}
		}
		dProd := protectedManifestCacheProdReads.Load() - beforeProd
		dScans := protectedManifestCachePubDirScans.Load() - beforeScans
		dPubOps := protectedManifestCachePublishedOps.Load() - beforePubOps
		dWarmDirRes := protectedManifestCacheDirResolutions.Load() - afterWarmDirRes
		if dProd > 1 || dScans > 1 || dPubOps > 1 || dWarmDirRes != 0 {
			t.Fatalf("expected O(1) protected manifest cache with GTRON_SNAPSHOT_MANIFEST_CACHE=0 (<=1 each and 0 warm dir resolutions across 10 installs), got prodReads=%d pubScans=%d pubDecodes=%d warmDirRes=%d",
				dProd, dScans, dPubOps, dWarmDirRes)
		}
	})

	// P3-A: Malformed routing-page LRU entries panicking inside getRoutingPageLocked
	// (cachedAccountRouting.directory) and putRoutingPageIfLive (eviction) release
	// both c.mu and subordinate page mutexes without stranding.
	t.Run("p3_a_routing_page_lru_get_and_put_panic_release_mutexes", func(t *testing.T) {
		lockBounded := func(t *testing.T, mu *sync.Mutex, label string, stranded *bool) {
			t.Helper()
			done := make(chan struct{})
			go func() {
				mu.Lock()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				*stranded = true
				t.Fatalf("mutex %s stranded after routing page panic", label)
			}
		}

		stranded := false
		dir := t.TempDir()
		cfg := DefaultImmutableReadCacheConfig()
		cfg.AccountRoutingPageBytes = accountRoutingPageBytes * 2
		cfg.StorageRoutingPageBytes = hashedRoutingPageBytes * 2
		cache := newImmutableReadCache(dir, cfg)
		cache.storPageMu.Lock()
		cache.storDirPages.cap = 1
		cache.storPageMu.Unlock()
		defer func() {
			if !stranded {
				cache.Close()
			}
		}()

		// (a) Panic inside cachedAccountRouting.directory -> getRoutingPageLocked
		// MUST release cache.accPageMu!
		accKey := immutableAccountRoutingKey{path: "history/p3a-get.route"}
		badGetKey := immutableAccountPageKey{shard: accKey, index: 0}
		cache.accPageMu.Lock()
		badGetElem := cache.accDirPages.order.PushFront("malformed-get-page-entry")
		cache.accDirPages.items[badGetKey] = badGetElem
		cache.accPageMu.Unlock()

		accEntry := &cachedAccountRouting{
			key:      accKey,
			metadata: &accountRoutingMetadata{header: accountRoutingHeader{directories: 1}},
			parent:   cache,
		}
		getPanicCh := make(chan any, 1)
		go func() {
			var r any
			defer func() { getPanicCh <- r }()
			defer func() { r = recover() }()
			_, _ = accEntry.directory(ctx, 0)
		}()
		select {
		case rec := <-getPanicCh:
			if rec == nil {
				t.Fatal("expected panic inside cachedAccountRouting.directory")
			}
		case <-time.After(2 * time.Second):
			stranded = true
			t.Fatal("cachedAccountRouting.directory blocked during panic")
		}
		lockBounded(t, &cache.accPageMu, "accPageMu", &stranded)
		cache.accDirPages.order.Remove(badGetElem)
		delete(cache.accDirPages.items, badGetKey)
		cache.accPageMu.Unlock()

		// (b) Panic inside putRoutingPageIfLive -> lru.put eviction MUST release
		// BOTH cache.mu AND cache.storPageMu!
		storKey := immutableAccountRoutingKey{path: "history/p3a-put.route"}
		badPutKey := immutableAccountPageKey{shard: storKey, index: 0}
		newPutKey := immutableAccountPageKey{shard: storKey, index: 1}
		cache.storPageMu.Lock()
		badPutElem := cache.storDirPages.order.PushFront("malformed-evict-tail-entry")
		cache.storDirPages.items[badPutKey] = badPutElem
		cache.storPageMu.Unlock()

		notRetired := false
		putPanicCh := make(chan any, 1)
		go func() {
			var r any
			defer func() { putPanicCh <- r }()
			defer func() { r = recover() }()
			cache.putRoutingPageIfLive(&notRetired, "", &cache.storPageMu, cache.storDirPages, newPutKey, make([]byte, hashedRoutingPageBytes))
		}()
		select {
		case rec := <-putPanicCh:
			if rec == nil {
				t.Fatal("expected panic inside putRoutingPageIfLive eviction")
			}
		case <-time.After(2 * time.Second):
			stranded = true
			t.Fatal("putRoutingPageIfLive blocked during panic")
		}
		lockBounded(t, &cache.mu, "cache.mu", &stranded)
		cache.mu.Unlock()
		lockBounded(t, &cache.storPageMu, "storPageMu", &stranded)
		cache.storDirPages.reset()
		cache.storPageMu.Unlock()
	})
}

func TestStorage11_12_Round12_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// R11-P1-01: Bounded retired metadata GC on a staging-bound directory MUST
	// retire state-domain-change history metadata atomically by complete 3-leg
	// trio across sweep windows (342 trios = 1,026 refs > retiredMetadataSweepLimit=1024),
	// never bisecting a trio and never wedging staged publication.
	t.Run("r11_p1_01_bounded_metadata_gc_342_staged_trios_atomic", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xA1}).Hex()}

		// Build 342 complete retired state-history trios (1,026 refs) whose files
		// are absent on disk (already pruned) and GC-eligible on staging!
		const numTrios = 342
		retired := make([]SegmentRef, 0, numTrios*3)
		for i := 0; i < numTrios; i++ {
			tx := uint64(i + 1)
			base := fmt.Sprintf("history/state-domain-change-%d-%d-%04x", tx, tx, i)
			hSum := checksumBytes([]byte(fmt.Sprintf("h-%d", i)))
			iSum := checksumBytes([]byte(fmt.Sprintf("i-%d", i)))
			aSum := checksumBytes([]byte(fmt.Sprintf("a-%d", i)))
			retired = append(retired,
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: tx, ToTxNum: tx, Path: base + ".seg", Size: 64, Checksum: hSum},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: tx, ToTxNum: tx, Path: base + ".idx", Size: 32, Checksum: iSum},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: tx, ToTxNum: tx, Path: base + ".kv", Size: 48, Checksum: aSum},
			)
		}
		m0 := NewManifestForChain(0, 0, nil, chain)
		m0.Generation = 2
		m0.Retired = retired
		if err := PublishManifest(dir, m0); err != nil {
			t.Fatal(err)
		}

		// Bind a real zero-binding staging manager so all 342 trios are CanGCCold==true!
		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xA1}, NetworkID: 1,
			SourceID: [32]byte{61}, TargetID: [32]byte{62},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// Verify direct partial-trio drop (dropping only 2 of 3 legs) IS rejected by publication gate!
		mPartialDrop := cloneManifest(m0)
		mPartialDrop.Generation = 3
		mPartialDrop.Retired = append([]SegmentRef(nil), m0.Retired[2:]...) // bisects first trio!
		if err := PublishManifest(dir, mPartialDrop); err == nil || !strings.Contains(err.Error(), "partially drops retired state-history trio") {
			t.Fatalf("expected uncoordinated partial trio drop to fail closed, got: %v", err)
		}

		runner := &Runner{cfg: Config{Dir: dir}}
		agg := NewAggregator(dir)

		// Pass 1: sweeps at most 341 complete trios (1,023 refs) cleanly, leaving 1 complete trio (3 refs)!
		disk1, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		m1, sweep1, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 0, nil, disk1, nil)
		if err != nil {
			t.Fatalf("Pass 1 staged bounded retired metadata GC failed (wedged): %v", err)
		}
		if sweep1.Removed != 341*3 || len(m1.Retired) != 3 {
			t.Fatalf("Pass 1 expected 1023 removed (341 complete trios) and 3 remaining (1 complete trio), got removed=%d remaining=%d",
				sweep1.Removed, len(m1.Retired))
		}
		// Remaining 3 refs MUST still form 1 complete trio!
		if _, remainingIDs, err := retiredHistoryStagingTrios(m1); err != nil || len(remainingIDs) != 1 {
			t.Fatalf("Pass 1 left incomplete/orphaned retired trio: ids=%d err=%v", len(remainingIDs), err)
		}

		// Pass 2: finishes the remaining 342nd complete trio cleanly!
		m2, sweep2, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 0, nil, m1, nil)
		if err != nil {
			t.Fatalf("Pass 2 staged bounded retired metadata GC failed: %v", err)
		}
		if sweep2.Removed != 3 || len(m2.Retired) != 0 {
			t.Fatalf("Pass 2 expected 3 removed and 0 remaining, got removed=%d remaining=%d", sweep2.Removed, len(m2.Retired))
		}
	})

	// R11-P1-02: Multiple distinct retired staging content IDs resolving to the
	// same physical file MUST defer deletion (DeferredForStaging=true) instead of
	// recursively nesting WithColdGCLease on Go's non-reentrant RWMutex.
	t.Run("r11_p1_02_multi_id_alias_staging_prune_defers_without_deadlock", func(t *testing.T) {
		dir := t.TempDir()
		extDir := t.TempDir()
		if err := os.Symlink(extDir, filepath.Join(dir, "tierA")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		if err := os.Symlink(extDir, filepath.Join(dir, "tierB")); err != nil {
			t.Fatal(err)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xA2}).Hex()}

		// Shared physical .seg file aliased by TWO distinct retired trios (different tx ranges / IDs)!
		sharedSegBytes := []byte("r12-shared-seg-two-staging-ids")
		if err := os.WriteFile(filepath.Join(extDir, "shared.seg"), sharedSegBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		idx1 := []byte("idx-trio-1")
		acc1 := []byte("acc-trio-1")
		idx2 := []byte("idx-trio-2")
		acc2 := []byte("acc-trio-2")
		if err := os.WriteFile(filepath.Join(extDir, "shared.idx"), idx1, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(extDir, "shared.kv"), acc1, 0o644); err != nil {
			t.Fatal(err)
		}
		// Give trio1 and trio2 DIFFERENT tx ranges [1,1] vs [2,2] so they produce
		// 2 DISTINCT staging ContentIDs sharing the exact same physical files!
		trio1 := []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "tierA/shared.seg", Size: uint64(len(sharedSegBytes)), Checksum: checksumBytes(sharedSegBytes)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 1, Path: "tierA/shared.idx", Size: uint64(len(idx1)), Checksum: checksumBytes(idx1)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 1, Path: "tierA/shared.kv", Size: uint64(len(acc1)), Checksum: checksumBytes(acc1)},
		}
		trio2 := []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 2, ToTxNum: 2, Path: "tierB/shared.seg", Size: uint64(len(sharedSegBytes)), Checksum: checksumBytes(sharedSegBytes)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 2, ToTxNum: 2, Path: "tierB/shared.idx", Size: uint64(len(idx2)), Checksum: checksumBytes(idx2)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 2, ToTxNum: 2, Path: "tierB/shared.kv", Size: uint64(len(acc2)), Checksum: checksumBytes(acc2)},
		}
		m := NewManifestForChain(0, 0, nil, chain)
		m.Generation = 2
		m.Retired = append(append([]SegmentRef(nil), trio1...), trio2...)
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xA2}, NetworkID: 1,
			SourceID: [32]byte{63}, TargetID: [32]byte{64},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// Prove deterministically via a counting lease manager that withColdGCLeases
		// invokes WithColdGCLease ZERO times for >1 IDs (never nests) and EXACTLY ONCE
		// for 1 ID!
		mgr := &countingColdGCLeaseManager{}
		fnCalled := false
		okMulti, err := withColdGCLeases(mgr, [][32]byte{{1}, {2}}, func() error {
			fnCalled = true
			return nil
		})
		if err != nil || okMulti || mgr.calls != 0 || fnCalled {
			t.Fatalf("expected 0 lease calls and deferral for 2 IDs, got ok=%v err=%v calls=%d fnCalled=%v", okMulti, err, mgr.calls, fnCalled)
		}
		okSingle, err := withColdGCLeases(mgr, [][32]byte{{7}}, func() error {
			fnCalled = true
			return nil
		})
		if err != nil || !okSingle || mgr.calls != 1 || mgr.lastID != ([32]byte{7}) || !fnCalled {
			t.Fatalf("expected 1 lease call for single ID, got ok=%v err=%v calls=%d lastID=%x fnCalled=%v", okSingle, err, mgr.calls, mgr.lastID, fnCalled)
		}

		// Real staged multi-ID physical alias prune MUST defer without deleting!
		pruneRes, pruneErr := PruneRetiredSegmentFiles(dir)
		if pruneErr != nil {
			t.Fatalf("PruneRetiredSegmentFiles returned error: %v", pruneErr)
		}
		if !pruneRes.DeferredForStaging || pruneRes.FilesDeleted != 0 {
			t.Fatalf("expected multi-ID physical alias to defer without deleting, got %+v", pruneRes)
		}
		if _, err := os.Stat(filepath.Join(extDir, "shared.seg")); err != nil {
			t.Fatalf("multi-ID aliased physical file was unexpectedly deleted: %v", err)
		}
	})

	// R11-P1-03: Active leaf symlink (latest/current.json -> old.json) MUST be
	// rejected fail-closed by OpenLatestSegment, PruneRetiredSegmentFiles, and
	// protected-index lookups so pruning never unlinks the symlink's target.
	t.Run("r11_p1_03_active_leaf_symlink_rejected_by_protection_and_prune", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xA3)
		oldRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "latest/old.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r12-leaf-symlink-target")}})
		if err != nil {
			t.Fatal(err)
		}
		// Create leaf symlink latest/current.json -> old.json!
		if err := os.Symlink(filepath.Join(dir, "latest", "old.json"), filepath.Join(dir, "latest", "current.json")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		activeRef := oldRef
		activeRef.Path = "latest/current.json"
		m := NewManifest(1, 1, []SegmentRef{activeRef})
		m.Retired = []SegmentRef{oldRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		// (a) OpenLatestSegment MUST reject leaf symlink!
		if _, err := OpenLatestSegment(dir, activeRef); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected OpenLatestSegment to reject leaf symlink, got: %v", err)
		}
		// (b) PruneRetiredSegmentFiles MUST fail closed and preserve latest/old.json!
		if _, err := PruneRetiredSegmentFiles(dir); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected PruneRetiredSegmentFiles to fail closed on active leaf symlink, got: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "latest", "old.json")); err != nil {
			t.Fatalf("PruneRetiredSegmentFiles deleted target latest/old.json despite active leaf symlink: %v", err)
		}
		// (c) Protected-index lookup MUST fail closed solely due to active leaf symlink
		// (remove Retired=oldRef so old.json has NO independent retired protection!).
		mActiveOnly := NewManifest(1, 1, []SegmentRef{activeRef})
		mActiveOnly.Generation = 2
		if err := PublishManifest(dir, mActiveOnly); err != nil {
			t.Fatal(err)
		}
		tmp := filepath.Join(dir, ".overwrite-old.tmp")
		diffData := []byte("different-overwrite-bytes-r12")
		if err := os.WriteFile(tmp, diffData, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmp)
		if _, err := installImmutableSnapshotFile(dir, "latest/old.json", tmp, uint64(len(diffData)), checksumBytes(diffData), nil); err == nil {
			t.Fatal("expected installImmutableSnapshotFile over latest/old.json to fail closed when active leaf symlink exists (without retired ref)")
		}
	})

	// R11-P1-04: Observed file instability during hashing (replacement or deletion
	// mid-hash) MUST return an error — failing verifyPhysicalSegmentRefsExist AND
	// causing attemptRemoveUnreferencedBuiltOutput to retry without unlinking the
	// replacement file.
	t.Run("r11_p1_04_file_instability_during_hash_fails_verification_and_cleanup", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		origBytes := []byte("r12-p104-original-bytes-payload!")
		replBytes := []byte("r12-p104-replaced-bytes-payload!")
		rel := "history/instability.seg"
		abs := filepath.Join(dir, rel)
		if err := os.WriteFile(abs, origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		ref := SegmentRef{Path: rel, Size: uint64(len(origBytes)), Checksum: checksumBytes(origBytes)}

		// (a) File replaced mid-hash -> verifyPhysicalSegmentRefsExist MUST fail!
		canonAbs := canonicalSnapshotPath(abs)
		var swapped atomic.Bool
		prevHook := testDuringImmutableFileHashHook
		testDuringImmutableFileHashHook = func(p string) {
			if canonicalSnapshotPath(p) == canonAbs && swapped.CompareAndSwap(false, true) {
				_ = os.Remove(abs)
				_ = os.WriteFile(abs, replBytes, 0o644)
			}
		}
		err := verifyPhysicalSegmentRefsExist(dir, []SegmentRef{ref})
		testDuringImmutableFileHashHook = prevHook
		if !errors.Is(err, errPendingOutputPhysicalCheck) || !strings.Contains(err.Error(), "changed identity during hashing") {
			t.Fatalf("expected verifyPhysicalSegmentRefsExist to reject mid-hash file replacement, got: %v", err)
		}

		// (b) File replaced mid-hash during cleanup -> attemptRemoveUnreferencedBuiltOutput
		// MUST return Retry and MUST NOT unlink the replacement file!
		if err := os.WriteFile(abs, origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		swapped.Store(false)
		testDuringImmutableFileHashHook = func(p string) {
			if canonicalSnapshotPath(p) == canonAbs && swapped.CompareAndSwap(false, true) {
				_ = os.Remove(abs)
				_ = os.WriteFile(abs, replBytes, 0o644)
			}
		}
		outcome := attemptRemoveUnreferencedBuiltOutput(dir, nil, builtOutputCleanupCandidate{ref: ref})
		testDuringImmutableFileHashHook = prevHook
		if outcome != builtOutputReclaimRetry {
			t.Fatalf("expected cleanup encountering mid-hash replacement to return Retry, got %v", outcome)
		}
		got, err := os.ReadFile(abs)
		if err != nil || !bytes.Equal(got, replBytes) {
			t.Fatalf("cleanup unlinked or corrupted replacement file after mid-hash swap: got=%q err=%v", got, err)
		}

		// (c) File deleted mid-hash -> hashImmutableSnapshotFileWithFingerprint MUST return error!
		deleted := false
		testDuringImmutableFileHashHook = func(p string) {
			if canonicalSnapshotPath(p) == canonAbs && !deleted {
				deleted = true
				_ = os.Remove(abs)
			}
		}
		_, _, _, _, hashErr := hashImmutableSnapshotFileWithFingerprint(abs)
		testDuringImmutableFileHashHook = prevHook
		if hashErr == nil || !strings.Contains(hashErr.Error(), "changed or disappeared during hashing") {
			t.Fatalf("expected mid-hash deletion to return error, got: %v", hashErr)
		}
	})

	// R11-P1-05: Standalone writers preserve OwnerEpoch and PhysPath in deferred
	// cleanup candidates so retargeting a tier symlink to a newer owner's
	// identical-byte file can never unlink the newer owner's file.
	t.Run("r11_p1_05_standalone_writer_preserves_owner_epoch_and_phys_key", func(t *testing.T) {
		dir := t.TempDir()
		extDir1 := t.TempDir()
		extDir2 := t.TempDir()
		if err := os.Symlink(extDir1, filepath.Join(dir, "tierA")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		// Hold a PinHistoryReadView lease on unrelated dirOther so standalone sync-failure
		// cleanup queues its candidate in abandonedBuiltOutputs!
		dirOther := t.TempDir()
		if err := PublishManifest(dirOther, NewManifest(0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		mgrOther, err := OpenManager(dirOther)
		if err != nil {
			t.Fatal(err)
		}
		_, releaseOther, err := mgrOther.PinHistoryReadView()
		if err != nil {
			t.Fatal(err)
		}
		defer releaseOther()

		owner := coldBuilderOwner(0xA5)
		entries := []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r12-standalone-owner-epoch")}}
		refSpec := SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "tierA/standalone.json",
		}
		errSync := errors.New("injected standalone tierA dir sync failure")
		tierACanon := canonicalSnapshotPath(filepath.Join(dir, "tierA"))
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == tierACanon {
				return errSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, writeErr := WriteLatestSegment(dir, refSpec, entries)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(writeErr, errSync) {
			t.Fatalf("expected standalone WriteLatestSegment to fail on dir sync, got: %v", writeErr)
		}
		// Verify candidate was queued with NON-ZERO OwnerEpoch AND pinned extDir1 PhysKey!
		canonDir := normalizeImmutableReadCacheDir(dir)
		abandonedBuiltOutputs.mu.Lock()
		dirMap := abandonedBuiltOutputs.byDir[canonDir]
		if len(dirMap) != 1 {
			abandonedBuiltOutputs.mu.Unlock()
			t.Fatalf("expected 1 queued standalone cleanup candidate, got %d", len(dirMap))
		}
		var queued builtOutputCleanupCandidate
		for _, c := range dirMap {
			queued = c
		}
		abandonedBuiltOutputs.mu.Unlock()
		wantExt1Phys := canonicalSnapshotPath(filepath.Join(extDir1, "standalone.json"))
		if queued.ownerEpoch == 0 || queued.physKey != wantExt1Phys {
			t.Fatalf("standalone cleanup candidate lost provenance: ownerEpoch=%d physKey=%q wantPhys=%q",
				queued.ownerEpoch, queued.physKey, wantExt1Phys)
		}

		// Retarget tierA -> extDir2 and let a NEWER standalone writer create identical bytes there!
		if err := os.Remove(filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(extDir2, filepath.Join(dir, "tierA")); err != nil {
			t.Fatal(err)
		}
		if _, err := WriteLatestSegment(dir, refSpec, entries); err != nil {
			t.Fatalf("newer standalone WriteLatestSegment into extDir2 failed: %v", err)
		}

		// Release read lease and drain via PruneRetiredSegmentFiles -> MUST NOT delete extDir2's file!
		releaseOther()
		if _, err := PruneRetiredSegmentFiles(dir); err != nil {
			t.Fatalf("PruneRetiredSegmentFiles: %v", err)
		}
		if pendingAbandonedBuiltOutputCount(dir) != 0 {
			t.Fatalf("expected queued candidate to be retired after symlink retarget, remaining=%d", pendingAbandonedBuiltOutputCount(dir))
		}
		if _, statErr := os.Stat(filepath.Join(extDir2, "standalone.json")); statErr != nil {
			t.Fatalf("deferred standalone cleanup deleted newer owner's identical-byte file in extDir2: %v", statErr)
		}
	})

	// R11-P2-01: Staged MigrateHistoryV7 retry after a post-rename sync failure
	// (when the migrated V8 trio is already current on disk) MUST reconcile
	// pending cold bindings and restore staging readiness before returning nil.
	t.Run("r11_p2_01_staged_v7_already_current_retry_reconciles_and_restores_readiness", func(t *testing.T) {
		dir := t.TempDir()
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xB1}).Hex(), ForkConfigHash: "sha256:" + strings.TrimPrefix((common.Hash{0xB2}).Hex(), "0x")}
		blocks := make([]rawdb.HistoryStagingBlockProof, rawdb.StateHistoryChunkBucketBlocks)
		ranges := make([]*rawdb.StateTxRange, len(blocks))
		for i := range blocks {
			b := uint64(1024 + i)
			hash := common.Hash{byte(i), byte(i >> 8), 0xB1}
			blocks[i] = rawdb.HistoryStagingBlockProof{Number: b, Hash: hash, BeginTxNum: b, EndTxNum: b}
			ranges[i] = &rawdb.StateTxRange{BlockNum: b, BlockHash: hash, BeginTxNum: b, EndTxNum: b}
		}
		ch := binaryStateDomainChange(1024, 1024, 1, "r12-v7-retry")
		ch.BlockHash = blocks[0].Hash
		h, idx, acc, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1024, ToTxNum: 2047,
			Path: "history/state-domain-change-1024-2047.seg",
		}, []*rawdb.StateDomainChange{ch}, ranges)
		if err != nil {
			t.Fatal(err)
		}
		mOrig := NewManifestForChain(1024, 2047, []SegmentRef{h, idx, acc}, chain)
		mOrig.Generation = 2
		if err := PublishManifest(dir, mOrig); err != nil {
			t.Fatal(err)
		}

		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xB1}, NetworkID: 1,
			SourceID: [32]byte{65}, TargetID: [32]byte{66},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := staging.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
			t.Fatal(err)
		}
		for _, row := range ranges {
			if err := rawdb.WriteStateTxRange(hot, row.BlockNum, row.BlockHash, row.BeginTxNum, row.EndTxNum); err != nil {
				t.Fatal(err)
			}
		}
		needed := make([]bool, len(blocks))
		for i := range needed {
			needed[i] = true
		}
		spans, err := BuildHistoryStagingColdSpans(ctx, dir, mOrig, blocks, needed)
		if err != nil || len(spans) != 1 {
			t.Fatalf("BuildHistoryStagingColdSpans: len=%d err=%v", len(spans), err)
		}
		origBinding := rawdb.HistoryStagingColdBinding{
			Version: rawdb.HistoryStagingFormatVersion, Bucket: 1, Epoch: 1, BindingEpoch: 1,
			ManifestEpoch: mOrig.Generation, Spans: spans,
		}
		if err := staging.CertifyColdRange(ctx, origBinding, func() error {
			return VerifyHistoryStagingColdBinding(ctx, dir, mOrig, origBinding, blocks)
		}); err != nil {
			t.Fatalf("CertifyColdRange: %v", err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// Attempt 1: fail post-rename root sync -> manifest renamed to V8 (gen 3), staging left unready!
		dirCanon := canonicalSnapshotPath(dir)
		errPostSync := errors.New("injected V7 post-rename manifest sync failure")
		prevPost := testWriteManifestPostRenameSyncHook
		testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == dirCanon {
				return errPostSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx})
		testWriteManifestPostRenameSyncHook = prevPost
		if !errors.Is(err, errPostSync) {
			t.Fatalf("expected Attempt 1 post-rename sync failure, got: %v", err)
		}
		bound, ok := historyStagingRetentionFor(dir)
		if !ok || bound.isReady() {
			t.Fatalf("expected staging binding to be unready after post-rename sync failure: ok=%v ready=%v", ok, ok && bound.isReady())
		}
		if rel, readErr := AcquireHistoryStagingPublicationRead(ctx, dir); readErr == nil {
			rel()
			t.Fatal("expected AcquireHistoryStagingPublicationRead to reject while staging unready")
		}

		// Attempt 2: retry sees AlreadyCurrent==1, MigratedTrios==0 -> MUST sync root,
		// reconcile cold binding to V8 trio, and restore staging readiness!
		res2, err := MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx})
		if err != nil {
			t.Fatalf("Attempt 2 already-current staged V7 retry failed: %v", err)
		}
		if res2.AlreadyCurrent != 1 || res2.MigratedTrios != 0 {
			t.Fatalf("expected AlreadyCurrent=1 MigratedTrios=0 on retry, got %+v", res2)
		}
		if !bound.isReady() {
			t.Fatal("expected staging binding to be ready after already-current V7 retry")
		}
		rel, err := AcquireHistoryStagingPublicationRead(ctx, dir)
		if err != nil {
			t.Fatalf("AcquireHistoryStagingPublicationRead failed after recovery: %v", err)
		}
		rel()
		afterManifest, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		_, activeIDs, err := activeHistoryStagingTrios(afterManifest)
		if err != nil || len(activeIDs) != 1 {
			t.Fatalf("activeHistoryStagingTrios: len=%d err=%v", len(activeIDs), err)
		}
		rebound, hasRebound, err := staging.ReadColdBindingAt(1, 1)
		if err != nil || !hasRebound || rebound.ManifestEpoch != 3 || len(rebound.Spans) != 1 || rebound.Spans[0].ContentID != activeIDs[0] || rebound.Spans[0].ContentID == origBinding.Spans[0].ContentID {
			t.Fatalf("expected persisted cold binding updated to epoch 3 exact V8 ContentID %x, got has=%v binding=%+v err=%v", activeIDs[0], hasRebound, rebound, err)
		}
	})

	// R11-P2-02: reconcileSnapshotBuildStageBlock MUST confirm manifest root-dir
	// durability BEFORE persisting recovered StageSnapshotBuild to DB.
	t.Run("r11_p2_02_reconcile_snapshot_build_stage_syncs_manifest_root_before_db_write", func(t *testing.T) {
		recDir := t.TempDir()
		recDB := rawdb.NewMemoryDatabase()
		defer recDB.Close()
		hash15 := writeColdBuilderCanonicalBlock(t, recDB, 15)
		if err := rawdb.WriteStateTxRange(recDB, 15, hash15, 1, 150); err != nil {
			t.Fatal(err)
		}
		recCh := binaryStateDomainChange(15, 150, 1, "r12-rec-sync")
		recCh.BlockHash = hash15
		recH, recI, recA, err := writeStateDomainChangeBinaryFilesWithAccessor(recDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 1, ToTxNum: 150, Path: "history/state-domain-change-1-150.seg",
		}, []*rawdb.StateDomainChange{recCh}, []*rawdb.StateTxRange{{BlockNum: 15, BlockHash: hash15, BeginTxNum: 1, EndTxNum: 150}})
		if err != nil {
			t.Fatal(err)
		}
		recM := NewManifest(1, 150, []SegmentRef{recH, recI, recA})
		if err := PublishManifest(recDir, recM); err != nil {
			t.Fatal(err)
		}
		recChain := &coldBuilderChain{db: recDB, solidified: 15, canonicalHashes: map[uint64]common.Hash{15: hash15}}
		recRunner := NewRunner(recChain, Config{Dir: recDir, Enabled: true, HistoryDataset: SegmentDatasetStateDomainChange})
		domainCfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

		errRootSync := errors.New("injected root sync failure before SnapshotBuild recovery write")
		recCanon := canonicalSnapshotPath(recDir)
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == recCanon {
				return errRootSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, _, err = recRunner.reconcileSnapshotBuildStageBlock(domainCfg, recDB, recDB, recM, 150, 15)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errRootSync) {
			t.Fatalf("expected reconcileSnapshotBuildStageBlock to fail on root sync error, got: %v", err)
		}
		if _, exists, err := rawdb.ReadStageProgressRow(recDB, rawdb.StageSnapshotBuild); err != nil || exists {
			t.Fatalf("reconcileSnapshotBuildStageBlock persisted StageSnapshotBuild despite root sync failure: exists=%v err=%v", exists, err)
		}
		// Restore sync -> succeeds and persists exact block 15 row to DB!
		blk, ok, err := recRunner.reconcileSnapshotBuildStageBlock(domainCfg, recDB, recDB, recM, 150, 15)
		if err != nil || !ok || blk != 15 {
			t.Fatalf("reconcileSnapshotBuildStageBlock after sync restored: blk=%d ok=%v err=%v", blk, ok, err)
		}
		persistedRow, persistedOK, err := rawdb.ReadStageProgressRow(recDB, rawdb.StageSnapshotBuild)
		if err != nil || !persistedOK || persistedRow.BlockNum != 15 || !persistedRow.HasBlockHash || persistedRow.BlockHash != hash15 {
			t.Fatalf("reread StageSnapshotBuild after recovery = %+v ok=%v err=%v, want block 15 hash %x", persistedRow, persistedOK, err, hash15)
		}
	})

	// R11-P2-03: Same-epoch replacement with shorter coverage or missing manifest
	// MUST NOT persist stale higher progress or event-log stage rows.
	t.Run("r11_p2_03_same_epoch_shorter_replacement_and_missing_manifest_stage_revalidation", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()

		// Stale manifest had HistoryBuildTxNum=200 & CommitmentFlushTxNum=200; live same-epoch replacement only covers 50!
		staleM := NewManifest(1, 200, nil)
		staleM.Progress = &Progress{HistoryBuildTxNum: 200, AccessorBuildTxNum: 200, LatestBuildTxNum: 200, CommitmentFlushTxNum: 200, HotPruneTxNum: 100}

		// (a) Missing manifest.json -> writeManifestProgressStagesForManifest MUST fail closed!
		if err := writeManifestProgressStagesForManifest(db, dir, staleM); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected ENOENT when manifest.json missing, got: %v", err)
		}
		if _, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotHistory); err != nil || exists {
			t.Fatalf("missing manifest wrote StageSnapshotHistory: exists=%v err=%v", exists, err)
		}

		// (b) Same-epoch shorter manifest on disk (HistoryBuildTxNum=50, CommitmentFlushTxNum=50) -> clamped to 50 (NOT 200 and NOT dropped to 0)!
		shorterM := NewManifest(1, 50, nil)
		shorterM.Progress = &Progress{HistoryBuildTxNum: 50, AccessorBuildTxNum: 50, LatestBuildTxNum: 50, CommitmentFlushTxNum: 50, HotPruneTxNum: 25}
		if err := PublishManifest(dir, shorterM); err != nil {
			t.Fatal(err)
		}
		if err := writeManifestProgressStagesForManifest(db, dir, staleM); err != nil {
			t.Fatalf("writeManifestProgressStagesForManifest on shorter live manifest: %v", err)
		}
		rowH, okH, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotHistory)
		if err != nil || !okH || rowH.BlockNum != 50 {
			t.Fatalf("expected StageSnapshotHistory clamped to 50 (not stale 200), got row=%+v ok=%v err=%v", rowH, okH, err)
		}
		rowCF, okCF, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotCommitmentFlush)
		if err != nil || !okCF || rowCF.BlockNum != 50 {
			t.Fatalf("expected StageSnapshotCommitmentFlush preserved & clamped to 50, got row=%+v ok=%v err=%v", rowCF, okCF, err)
		}

		// (c) writeEventLogBuildStageUpToMonotonicForDir: empty manifest on a fresh dir
		// is a clean no-op, stale manifest [1,20] fails closed when manifest.json is missing,
		// clamps down to shorter live [1,5], and never advances past caller's verified [1,10]
		// even if disk has [1,20].
		evDir := t.TempDir()
		evDB := rawdb.NewMemoryDatabase()
		defer evDB.Close()
		evHashes := make(map[uint64]common.Hash, 20)
		for b := uint64(1); b <= 20; b++ {
			evHashes[b] = writeColdBuilderCanonicalBlock(t, evDB, b)
		}
		if err := writeEventLogBuildStageMonotonicForDir(evDB, evDir, &Manifest{}); err != nil {
			t.Fatalf("empty manifest on fresh dir should be clean no-op, got: %v", err)
		}
		staleEvM := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 20, Path: "log/event-log-1-20.seg", SourceBlockHash: evHashes[20].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 20, Path: "log/event-log-1-20.idx"},
		})
		// Missing manifest fails closed!
		if err := writeEventLogBuildStageMonotonicForDir(evDB, evDir, staleEvM); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected ENOENT on missing manifest for event-log stage write, got: %v", err)
		}
		// Shorter live manifest [1,5] writes block 5, NOT 20!
		liveEvM := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/event-log-1-5.seg", SourceBlockHash: evHashes[5].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/event-log-1-5.idx"},
		})
		if err := PublishManifest(evDir, liveEvM); err != nil {
			t.Fatal(err)
		}
		if err := writeEventLogBuildStageMonotonicForDir(evDB, evDir, staleEvM); err != nil {
			t.Fatalf("writeEventLogBuildStageMonotonicForDir: %v", err)
		}
		evRow, evOK, err := rawdb.ReadStageProgressRow(evDB, rawdb.StageSnapshotEventLogBuild)
		if err != nil || !evOK || evRow.BlockNum != 5 {
			t.Fatalf("expected StageSnapshotEventLogBuild=5 from live manifest (not stale 20), got row=%+v ok=%v err=%v", evRow, evOK, err)
		}
		// Larger live manifest [1,10]+[11,20] when caller only proposed/verified [1,10] caps at 10!
		expandedEvM := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 10, Path: "log/event-log-1-10.seg", SourceBlockHash: evHashes[10].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 10, Path: "log/event-log-1-10.idx"},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 11, ToTxNum: 20, Path: "log/event-log-11-20.seg", SourceBlockHash: evHashes[20].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 11, ToTxNum: 20, Path: "log/event-log-11-20.idx"},
		})
		if err := PublishManifest(evDir, expandedEvM); err != nil {
			t.Fatal(err)
		}
		verified10M := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 10, Path: "log/event-log-1-10.seg", SourceBlockHash: evHashes[10].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 10, Path: "log/event-log-1-10.idx"},
		})
		if err := writeEventLogBuildStageMonotonicForDir(evDB, evDir, verified10M); err != nil {
			t.Fatalf("writeEventLogBuildStageMonotonicForDir(verified10M): %v", err)
		}
		evRow, evOK, err = rawdb.ReadStageProgressRow(evDB, rawdb.StageSnapshotEventLogBuild)
		if err != nil || !evOK || evRow.BlockNum != 10 {
			t.Fatalf("expected StageSnapshotEventLogBuild capped at verified 10 (not unverified disk 20), got row=%+v ok=%v err=%v", evRow, evOK, err)
		}
	})

	// R11-P2-04: checkDBHistoryStagingResetEpoch MUST propagate CurrentEpoch()
	// errors when staging identity is present without a reset intent.
	t.Run("r11_p2_04_check_db_staging_current_epoch_error_propagated", func(t *testing.T) {
		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xB4}, NetworkID: 1,
			SourceID: [32]byte{67}, TargetID: [32]byte{68},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		// Corrupt history-staging-epoch-v1 so CurrentEpoch() returns ErrHistoryStagingIncomplete!
		if err := hot.Delete([]byte("history-staging-epoch-v1")); err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 100, nil)
		m.Progress = &Progress{HistoryBuildTxNum: 100}
		if _, err := WriteSnapshotInstallProgress(hot, m); !errors.Is(err, rawdb.ErrHistoryStagingIncomplete) {
			t.Fatalf("expected WriteSnapshotInstallProgress to propagate ErrHistoryStagingIncomplete, got: %v", err)
		}
		if err := writeManifestProgressStagesForManifest(hot, "", m); !errors.Is(err, rawdb.ErrHistoryStagingIncomplete) {
			t.Fatalf("expected writeManifestProgressStagesForManifest to propagate ErrHistoryStagingIncomplete, got: %v", err)
		}
		if _, exists, err := rawdb.ReadStageProgressRow(hot, rawdb.StageSnapshotHistory); err != nil || exists {
			t.Fatalf("corrupt staging epoch still allowed StageSnapshotHistory write: exists=%v err=%v", exists, err)
		}
	})

	// R11-P2-05: latestBuildStageSeed MUST reject a hash-bound stage row when
	// neither hot nor cold storage has StateTxRange coverage proof for row.BlockNum.
	t.Run("r11_p2_05_latest_build_stage_seed_rejects_missing_tx_range", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		owner := coldBuilderOwner(0xB5)
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("r12-p205-no-range")); err != nil {
			t.Fatal(err)
		}
		hash10 := writeColdBuilderCanonicalBlock(t, db, 10)
		_ = seedTestMuHashHead(t, db, 10, 100, hash10)
		// Publish a valid latest manifest (LatestStateTxNum=100), then delete
		// StateTxRange(10) seeded by seedTestMuHashHead so NO hot or cold range exists!
		if _, err := NewAggregator(dir).BuildLatestContext(ctx, db, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 100}); err != nil {
			t.Fatalf("BuildLatestContext: %v", err)
		}
		if err := rawdb.DeleteStateTxRange(db, 10); err != nil {
			t.Fatal(err)
		}
		if err := writeSnapshotBuildStage(db, rawdb.StageSnapshotLatestBuild, 10, hash10); err != nil {
			t.Fatal(err)
		}
		ch := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: map[uint64]common.Hash{10: hash10}}
		runner := NewRunner(ch, Config{Dir: dir, Enabled: true, LatestBuildBlocks: 1})

		// Missing StateTxRange -> MUST reject (ok=false) despite LatestStateTxNum=100!
		if _, ok, hadStage, err := runner.latestBuildStageSeed(); err != nil || ok || !hadStage {
			t.Fatalf("expected latestBuildStageSeed to reject unproven missing tx-range, got ok=%v hadStage=%v err=%v", ok, hadStage, err)
		}
		// Writing StateTxRange(10, EndTxNum=100) provides positive proof -> now ok=true!
		if err := rawdb.WriteStateTxRange(db, 10, hash10, 1, 100); err != nil {
			t.Fatal(err)
		}
		if blk, ok, hadStage, err := runner.latestBuildStageSeed(); err != nil || !ok || !hadStage || blk != 10 {
			t.Fatalf("expected latestBuildStageSeed to accept once StateTxRange proves coverage, got blk=%d ok=%v hadStage=%v err=%v", blk, ok, hadStage, err)
		}
	})

	// R11-P2-06: Abandoned-output queue applies explicit backpressure once
	// maxAbandonedOutputsPerDir is reached (never silently discarding candidates),
	// and automatically drains & lifts backpressure once reader leases release.
	t.Run("r11_p2_06_abandoned_queue_backpressure_never_silently_drops", func(t *testing.T) {
		prevPerDir := maxAbandonedOutputsPerDir
		maxAbandonedOutputsPerDir = 3
		defer func() { maxAbandonedOutputsPerDir = prevPerDir }()

		dir := t.TempDir()
		if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		dirOther := t.TempDir()
		if err := PublishManifest(dirOther, NewManifest(0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		mgrOther, err := OpenManager(dirOther)
		if err != nil {
			t.Fatal(err)
		}
		_, releaseOther, err := mgrOther.PinHistoryReadView()
		if err != nil {
			t.Fatal(err)
		}
		defer releaseOther()

		// Create & abandon 3 files while read lease is held -> fills per-dir cap (3).
		createdPaths := make([]string, 3)
		for i := 0; i < 3; i++ {
			rel := fmt.Sprintf("history/bp-%d.seg", i)
			data := []byte(fmt.Sprintf("bp-data-%d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".bp-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			scope := newPendingOutputScope(dir)
			if _, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), scope); err != nil {
				scope.Release()
				t.Fatalf("install %d: %v", i, err)
			}
			cands := scope.CreatedCandidates()
			scope.Release()
			reclaimUnreferencedBuiltOutputs(dir, nil, cands...)
			createdPaths[i] = rel
		}
		if got := pendingAbandonedBuiltOutputCount(dir); got != 3 {
			t.Fatalf("expected 3 queued abandoned candidates, got %d", got)
		}

		// 4th install while saturated & lease still held MUST fail with errAbandonedOutputQueueFull!
		tmp4 := filepath.Join(dir, ".bp-4.tmp")
		if err := os.WriteFile(tmp4, []byte("bp-data-4"), 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmp4)
		if _, err := installImmutableSnapshotFile(dir, "history/bp-4.seg", tmp4, 9, checksumBytes([]byte("bp-data-4")), nil); !errors.Is(err, errAbandonedOutputQueueFull) {
			t.Fatalf("expected errAbandonedOutputQueueFull backpressure at cap=3, got: %v", err)
		}
		// All 3 earlier candidates MUST still be tracked (zero silent drops)!
		if got := pendingAbandonedBuiltOutputCount(dir); got != 3 {
			t.Fatalf("backpressure dropped queued candidates: got %d want 3", got)
		}

		// Release read lease -> 4th install automatically drains all 3 abandoned files and succeeds!
		releaseOther()
		if outcome, err := installImmutableSnapshotFile(dir, "history/bp-4.seg", tmp4, 9, checksumBytes([]byte("bp-data-4")), nil); err != nil || !outcome.Created {
			t.Fatalf("expected 4th install to drain abandoned queue and succeed after lease release: outcome=%+v err=%v", outcome, err)
		}
		if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
			t.Fatalf("expected abandoned queue to drain to 0, got %d", got)
		}
		for _, rel := range createdPaths {
			if _, statErr := os.Stat(filepath.Join(dir, rel)); !os.IsNotExist(statErr) {
				t.Fatalf("abandoned file %q was not reclaimed after drain: statErr=%v", rel, statErr)
			}
		}
	})

	// R11-P2-07: Protected-manifest cache lookup is strictly O(1) across D=24
	// distinct ordinary subdirectories — warm cache hits perform ZERO directory
	// resolutions, ZERO manifest reads, ZERO published dir scans, and ZERO decodes.
	t.Run("r11_p2_07_protected_manifest_cache_o1_zero_dir_resolutions_across_D_dirs", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xB7)
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xB7}).Hex()}
		_, privKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		const numDirs = 24
		refs := make([]SegmentRef, 0, numDirs)
		for i := 0; i < numDirs; i++ {
			rel := fmt.Sprintf("latest/sub%02d/item.json", i)
			ref, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1), Path: rel,
			}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte(fmt.Sprintf("val-%02d", i))}})
			if err != nil {
				t.Fatal(err)
			}
			refs = append(refs, ref)
		}
		if err := PublishManifest(dir, NewManifestForChain(1, numDirs, refs, chain)); err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dir, privKey); err != nil {
			t.Fatal(err)
		}

		// Install #0 warms the protected index (indexes all 24 dirs once).
		warmTmp := filepath.Join(dir, ".warm-0.tmp")
		if err := os.WriteFile(warmTmp, []byte("warm-0"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := installImmutableSnapshotFile(dir, "history/o1-0.seg", warmTmp, 6, checksumBytes([]byte("warm-0")), nil); err != nil {
			t.Fatalf("warm install: %v", err)
		}

		// Installs #1..#10 MUST perform 0 prod reads, 0 pub scans, 0 pub decodes, AND 0 dir resolutions!
		bProd := protectedManifestCacheProdReads.Load()
		bScans := protectedManifestCachePubDirScans.Load()
		bPubOps := protectedManifestCachePublishedOps.Load()
		bDirRes := protectedManifestCacheDirResolutions.Load()
		for i := 1; i <= 10; i++ {
			rel := fmt.Sprintf("history/o1-%d.seg", i)
			data := []byte(fmt.Sprintf("o1-body-%d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".o1-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil); err != nil {
				t.Fatalf("install %d: %v", i, err)
			}
		}
		dProd := protectedManifestCacheProdReads.Load() - bProd
		dScans := protectedManifestCachePubDirScans.Load() - bScans
		dPubOps := protectedManifestCachePublishedOps.Load() - bPubOps
		dDirRes := protectedManifestCacheDirResolutions.Load() - bDirRes
		if dProd != 0 || dScans != 0 || dPubOps != 0 || dDirRes != 0 {
			t.Fatalf("expected strictly O(1) warm cache hits across D=%d dirs (0 reads/scans/decodes/dirResolutions), got prodReads=%d pubScans=%d pubDecodes=%d dirRes=%d",
				numDirs, dProd, dScans, dPubOps, dDirRes)
		}
	})

	// R11-P2-08: Validated publication (BuildEventLogsFromReader / cold_builder /
	// MigrateEventLogsV4) verifies and syncs outputs ONCE (never double-hashing
	// newly installed unauthenticated files even when verifiedStat LRU is full).
	t.Run("r11_p2_08_validated_publication_verifies_and_syncs_once_on_full_lru", func(t *testing.T) {
		prevCap := maxVerifiedStatPathsPerDir
		maxVerifiedStatPathsPerDir = 4
		defer func() { maxVerifiedStatPathsPerDir = prevCap }()

		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		// Fill verifiedStat LRU for dir to full capacity (4 entries).
		for i := 0; i < 4; i++ {
			rel := fmt.Sprintf("history/fill-lru-%d.seg", i)
			data := []byte(fmt.Sprintf("fill-lru-%d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".fill-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			sz, cs, fp, stable, err := hashImmutableSnapshotFileWithFingerprint(tmp)
			if err != nil || !stable {
				t.Fatalf("fill %d: stable=%v err=%v", i, stable, err)
			}
			if _, err := installImmutableSnapshotFileWithAuth(dir, rel, tmp, sz, cs, nil, "", &fp); err != nil {
				t.Fatalf("install fill %d: %v", i, err)
			}
		}

		// (a) BuildEventLogsFromReaderWithBuildOptions (V2 event-log pair):
		// Assert EACH published file is hashed EXACTLY ONCE (not 0, not 2) and output
		// dir is synced ONCE during publication!
		hashesByFile := make(map[string]int)
		var hashMu sync.Mutex
		prevHashHook := testDuringImmutableFileHashHook
		testDuringImmutableFileHashHook = func(abs string) {
			hashMu.Lock()
			hashesByFile[canonicalSnapshotPath(abs)]++
			hashMu.Unlock()
		}
		dirSyncs := make(map[string]int)
		var syncMu sync.Mutex
		prevSyncHook := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(target string) error {
			syncMu.Lock()
			dirSyncs[canonicalSnapshotPath(target)]++
			syncMu.Unlock()
			return syncSnapshotDir(target)
		}
		defer func() {
			testDuringImmutableFileHashHook = prevHashHook
			syncSnapshotOutputDirHook = prevSyncHook
		}()

		beforeHashes := verifiedStatFallbackHashes.Load()
		res, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&mutatingEventLogReader{eventLogRowsReader: eventLogRowsReader{rows: makeTestEventLogRows(1, 2)}},
			1, 2, EventLogBuildOptions{Version: EventLogSegmentVersion},
		)
		if err != nil {
			t.Fatalf("BuildEventLogsFromReaderWithBuildOptions: %v", err)
		}
		hashDelta := verifiedStatFallbackHashes.Load() - beforeHashes
		if hashDelta != uint64(len(res.Segments)) {
			t.Fatalf("expected exactly %d publication hashes (1 per file), got %d", len(res.Segments), hashDelta)
		}
		for _, seg := range res.Segments {
			phys := canonicalSnapshotPath(filepath.Join(dir, seg.Path))
			if got := hashesByFile[phys]; got != 1 {
				t.Fatalf("expected file %q hashed exactly once during V2 event publication, got %d", seg.Path, got)
			}
		}
		logDirPhys := canonicalSnapshotPath(filepath.Join(dir, "log"))
		// 2 installs + 1 publication sync = 3 (not 4 from duplicate pre-validate sync!)
		if got := dirSyncs[logDirPhys]; got != len(res.Segments)+1 {
			t.Fatalf("expected %d log dir syncs (%d installs + 1 publish, no duplicate sync), got %d", len(res.Segments)+1, len(res.Segments), got)
		}

		// (b) MigrateEventLogsV4 (V4 event-log migration with full LRU immediately
		// before publication via testBeforeMigrateV4PublishHook):
		// Verify exact 1 hash per published output file and exactly 1 publish log dir sync!
		var beforeMigHashes uint64
		prevMigHook := testBeforeMigrateV4PublishHook
		testBeforeMigrateV4PublishHook = func(d string) {
			// Evict V4 outputs from the 4-slot verifiedStat LRU right before
			// integrateWithManifestValidated so publication MUST hash every published
			// file via fallback path (proving exact 1 hash/file, never 0 or 2!).
			for i := 0; i < 4; i++ {
				rel := fmt.Sprintf("history/fill-lru-%d.seg", i)
				phys := filepath.Join(d, rel)
				sz, cs, fp, stable, hErr := hashImmutableSnapshotFileWithFingerprint(phys)
				if hErr == nil && stable {
					recordVerifiedSnapshotFileFingerprint(d, rel, sz, cs, fp, true)
				}
			}
			hashMu.Lock()
			hashesByFile = make(map[string]int)
			hashMu.Unlock()
			syncMu.Lock()
			dirSyncs = make(map[string]int)
			syncMu.Unlock()
			beforeMigHashes = verifiedStatFallbackHashes.Load()
		}
		migRes, err := MigrateEventLogsV4(dir, EventLogV4MigrationOptions{FromBlock: 1, ToBlock: 2, ToBlockSet: true, Publish: true})
		testBeforeMigrateV4PublishHook = prevMigHook
		if err != nil || migRes == nil || !migRes.Published || len(migRes.Segments) == 0 {
			t.Fatalf("MigrateEventLogsV4: res=%+v err=%v", migRes, err)
		}
		if got := verifiedStatFallbackHashes.Load() - beforeMigHashes; got != uint64(len(migRes.Segments)) {
			t.Fatalf("expected exactly %d publication hashes during V4 migration, got %d", len(migRes.Segments), got)
		}
		for _, seg := range migRes.Segments {
			phys := canonicalSnapshotPath(filepath.Join(dir, seg.Path))
			if got := hashesByFile[phys]; got != 1 {
				t.Fatalf("expected migrated V4 file %q hashed exactly once during publication, got %d", seg.Path, got)
			}
		}
		if got := dirSyncs[logDirPhys]; got != 1 {
			t.Fatalf("expected exactly 1 log dir sync during V4 migration publication (no duplicate sync), got %d", got)
		}

		// (c) Cold builder OnePass() publishing state history trio on full LRU:
		cbDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(cbDir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		cbDB := rawdb.NewMemoryDatabase()
		defer cbDB.Close()
		cbOwner := coldBuilderOwner(0xD8)
		h1 := writeColdBuilderCanonicalBlock(t, cbDB, 1)
		h2 := writeColdBuilderCanonicalBlock(t, cbDB, 2)
		if err := rawdb.WriteStageProgressWithHash(cbDB, rawdb.StageFinish, 2, h2); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateTxRange(cbDB, 1, h1, 1, 1); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateTxRange(cbDB, 2, h2, 2, 2); err != nil {
			t.Fatal(err)
		}
		writeColdBuilderChange(t, cbDB, cbOwner, 1, 1, "cb-v1")
		writeColdBuilderChange(t, cbDB, cbOwner, 2, 2, "cb-v2")
		cbChain := &coldBuilderChain{db: cbDB, solidified: 2, canonicalHashes: map[uint64]common.Hash{1: h1, 2: h2}}
		cbRunner := NewRunner(cbChain, Config{
			Dir:                cbDir,
			Enabled:            true,
			HistoryWindow:      1,
			HistoryDataset:     SegmentDatasetStateDomainChange,
			HistoryCatchupMode: HistoryCatchupThroughput,
		})
		cbHistDirPhys := canonicalSnapshotPath(filepath.Join(cbDir, "history"))
		cbRootPhys := canonicalSnapshotPath(cbDir)
		var beforeCBHashes uint64
		cbHookFired := false
		prevCBHook := testBeforeColdPublicationHook
		testBeforeColdPublicationHook = func(pubDir string) {
			if canonicalSnapshotPath(pubDir) != cbRootPhys {
				return
			}
			cbHookFired = true
			// Force known fingerprint-cache misses immediately before cold publication
			// so publication MUST execute exactly one fallback hash per built file and
			// one output-directory sync (zero skipping AND zero duplicate hashing/syncing).
			pendingSnapshotOutputs.mu.Lock()
			delete(pendingSnapshotOutputs.verifiedStat, normalizeImmutableReadCacheDir(pubDir))
			pendingSnapshotOutputs.mu.Unlock()
			hashMu.Lock()
			hashesByFile = make(map[string]int)
			hashMu.Unlock()
			syncMu.Lock()
			dirSyncs = make(map[string]int)
			syncMu.Unlock()
			beforeCBHashes = verifiedStatFallbackHashes.Load()
		}
		cbRes, err := cbRunner.OnePass()
		testBeforeColdPublicationHook = prevCBHook
		if err != nil || !cbRes.Built || len(cbRes.Segments) == 0 {
			t.Fatalf("cold builder OnePass: res=%+v err=%v", cbRes, err)
		}
		if !cbHookFired {
			t.Fatal("expected testBeforeColdPublicationHook to fire before cold publication")
		}
		if got := verifiedStatFallbackHashes.Load() - beforeCBHashes; got != uint64(len(cbRes.Segments)) {
			t.Fatalf("expected exactly %d fallback publication hashes in cold builder, got %d", len(cbRes.Segments), got)
		}
		for _, seg := range cbRes.Segments {
			phys := canonicalSnapshotPath(filepath.Join(cbDir, seg.Path))
			if got := hashesByFile[phys]; got != 1 {
				t.Fatalf("expected cold builder file %q hashed exactly once during publication, got %d", seg.Path, got)
			}
		}
		if got := dirSyncs[cbHistDirPhys]; got != 1 {
			t.Fatalf("expected exactly 1 history dir sync during cold builder publication (no duplicate sync), got %d", got)
		}
	})
}

type countingColdGCLeaseManager struct {
	calls  int
	lastID [32]byte
}

func (m *countingColdGCLeaseManager) WithColdGCLease(id [32]byte, fn func() error) (bool, error) {
	m.calls++
	m.lastID = id
	if fn != nil {
		if err := fn(); err != nil {
			return false, err
		}
	}
	return true, nil
}

func TestStorage11_12_Round13_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// R12-P1-01: Shared content IDs across distinct concrete retired trios MUST
	// be tracked by concrete 3-path trio (not overwritten by contentID): GC drops
	// ONLY unlinked trio B while preserving present trio A, and uncoordinated
	// publication dropping B + 1 leg of A is rejected! Also verifies partially
	// present trios do not pollute missingByPath/requiredParents and deferred
	// cursor is preserved when active segments cancel eligible trios.
	t.Run("r12_p1_01_shared_content_id_concrete_trio_gc_and_partial_drop", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history-a"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dir, "history-b"), 0o755); err != nil {
			t.Fatal(err)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xD1}).Hex()}
		segData := []byte("shared-trio-seg-bytes")
		idxData := []byte("shared-trio-idx-bytes")
		accData := []byte("shared-trio-acc-bytes")
		// Trio A is PRESENT on disk; Trio B has IDENTICAL bytes/range/checksums
		// (same contentID!) at different paths and is UNLINKED on disk!
		for name, b := range map[string][]byte{
			"state-domain-change-1-1.seg": segData,
			"state-domain-change-1-1.idx": idxData,
			"state-domain-change-1-1.kv":  accData,
		} {
			if err := os.WriteFile(filepath.Join(dir, "history-a", name), b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		trioA := []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history-a/state-domain-change-1-1.seg", Size: uint64(len(segData)), Checksum: checksumBytes(segData)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 1, Path: "history-a/state-domain-change-1-1.idx", Size: uint64(len(idxData)), Checksum: checksumBytes(idxData)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 1, Path: "history-a/state-domain-change-1-1.kv", Size: uint64(len(accData)), Checksum: checksumBytes(accData)},
		}
		trioB := []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history-b/state-domain-change-1-1.seg", Size: uint64(len(segData)), Checksum: checksumBytes(segData)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 1, Path: "history-b/state-domain-change-1-1.idx", Size: uint64(len(idxData)), Checksum: checksumBytes(idxData)},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 1, Path: "history-b/state-domain-change-1-1.kv", Size: uint64(len(accData)), Checksum: checksumBytes(accData)},
		}
		idA, err := historyStagingTrioID([3]SegmentRef{trioA[0], trioA[1], trioA[2]})
		if err != nil {
			t.Fatal(err)
		}
		idB, err := historyStagingTrioID([3]SegmentRef{trioB[0], trioB[1], trioB[2]})
		if err != nil {
			t.Fatal(err)
		}
		if idA != idB {
			t.Fatalf("expected identical content IDs for trioA and trioB, got %x vs %x", idA, idB)
		}
		m := NewManifestForChain(0, 0, nil, chain)
		m.Generation = 2
		m.Retired = append(append([]SegmentRef(nil), trioA...), trioB...)
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xD1}, NetworkID: 1,
			SourceID: [32]byte{71}, TargetID: [32]byte{72},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// (a) GC sweep MUST drop ONLY unlinked trio B (3 refs) and keep present trio A (3 refs),
		// AND publishing the swept manifest MUST succeed cleanly!
		loadedM, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		sweep, err := prepareRetiredMetadataSweepWithFS(ctx, dir, loadedM, retiredMetadataSweepCursor{}, 64, retiredMetadataOS)
		if err != nil {
			t.Fatalf("shared-ID prepareRetiredMetadataSweepWithFS failed: %v", err)
		}
		if sweep.Removed != 3 || sweep.Manifest == nil || len(sweep.Manifest.Retired) != 3 {
			t.Fatalf("expected sweep to remove ONLY trio B (3 refs) and keep trio A (3 refs), got removed=%d remaining=%d", sweep.Removed, len(sweep.Manifest.Retired))
		}
		sweep.Manifest.Generation = loadedM.Generation + 1
		if err := PublishManifest(dir, sweep.Manifest); err != nil {
			t.Fatalf("shared-ID swept manifest publication wedged/failed: %v", err)
		}
		updated := sweep.Manifest
		for _, r := range updated.Retired {
			if !strings.HasPrefix(r.Path, "history-a/") {
				t.Fatalf("unexpected remaining retired ref %q (want history-a/*)", r.Path)
			}
		}

		// (b) Inverse case: re-publish both trios, delete ONLY 1 leg of trio A,
		// then uncoordinated publication dropping all of B + that 1 leg of A MUST be rejected!
		m2 := NewManifestForChain(0, 0, nil, chain)
		m2.Generation = updated.Generation + 1
		m2.Retired = append(append([]SegmentRef(nil), trioA...), trioB...)
		if err := PublishManifest(dir, m2); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, "history-a", "state-domain-change-1-1.kv")); err != nil {
			t.Fatal(err)
		}
		partialDrop := NewManifestForChain(0, 0, nil, chain)
		partialDrop.Generation = m2.Generation + 1
		partialDrop.Retired = []SegmentRef{trioA[0], trioA[1]} // dropped all of B + 1 leg of A!
		if err := PublishManifest(dir, partialDrop); err == nil || !strings.Contains(err.Error(), "partially drops retired state-history trio") {
			t.Fatalf("expected partial-trio drop on shared contentID to be rejected, got: %v", err)
		}

		// (c) Partial physical-trio missing-parent failure, ineligible trio, and
		// active cancellation with deferred-cursor preservation (§5.2):
		// - Trio C (history-c-gone/*): 1 leg present in existing dir, 2 legs absent under missing subdir -> skipped cleanly without polluting requiredParents.
		// - Trio D (history-d/*): absent on disk, eligible, but 1 leg still active in Segments -> cancelled cleanly while preserving deferred cursor for Trio E!
		// - Trio E (history-e/*): absent on disk, eligible, deferred by limit=3 -> cursor points at Trio E, and second sweep removes Trio E!
		for _, sub := range []string{"history-c", "history-d", "history-e"} {
			if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "history-c", "state-domain-change-2-2.seg"), segData, 0o644); err != nil {
			t.Fatal(err)
		}
		mkTrio := func(sub string, tx uint64, tag string) []SegmentRef {
			return []SegmentRef{
				{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: tx, ToTxNum: tx, Path: fmt.Sprintf("%s/state-domain-change-%d-%d.seg", sub, tx, tx), Size: 8, Checksum: checksumBytes([]byte(tag + "-s"))},
				{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: tx, ToTxNum: tx, Path: fmt.Sprintf("%s/state-domain-change-%d-%d.idx", sub, tx, tx), Size: 8, Checksum: checksumBytes([]byte(tag + "-i"))},
				{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: tx, ToTxNum: tx, Path: fmt.Sprintf("%s/state-domain-change-%d-%d.kv", sub, tx, tx), Size: 8, Checksum: checksumBytes([]byte(tag + "-k"))},
			}
		}
		trioC := mkTrio("history-c", 2, "trio-c")
		trioD := mkTrio("history-d", 3, "trio-d")
		trioE := mkTrio("history-e", 4, "trio-e")
		mEdge := NewManifestForChain(0, 0, []SegmentRef{trioD[0]}, chain) // D's .seg is still active!
		mEdge.Generation = m2.Generation + 1
		mEdge.Retired = append(append(append([]SegmentRef(nil), trioC...), trioD...), trioE...)
		sortSegments(mEdge.Retired)
		// Pass 1 with limit=4 (probeLimit=4):
		// - Trio C: 1 leg present in history-c -> 1 probe, skipped cleanly without polluting requiredParents.
		// - Trio D: all 3 legs absent -> 3 probes (total 4 <= 4), fills removal budget=3, then cancelled by active Segments!
		// - Trio E: plannedRemovals+3=6 > 4 -> deferred, setting Next cursor to Trio E!
		// Result: Removed=0, Deferred="", AND Next cursor MUST point at E (NOT wrap/drop)!
		sEdge1, err := prepareRetiredMetadataSweepWithFS(ctx, dir, mEdge, retiredMetadataSweepCursor{}, 4, retiredMetadataOS)
		if err != nil {
			t.Fatalf("prepareRetiredMetadataSweepWithFS(edge1): %v", err)
		}
		if sEdge1.Removed != 0 || sEdge1.Deferred != "" || !sEdge1.Next.Valid {
			t.Fatalf("expected active-cancelled trio D to preserve valid deferred cursor for E, got %+v", sEdge1)
		}
		// Pass 2 resuming from sEdge1.Next removes Trio E cleanly (3 rows)!
		sEdge2, err := prepareRetiredMetadataSweepWithFS(ctx, dir, mEdge, sEdge1.Next, 4, retiredMetadataOS)
		if err != nil {
			t.Fatalf("prepareRetiredMetadataSweepWithFS(edge2): %v", err)
		}
		if sEdge2.Removed != 3 || len(sEdge2.Manifest.Retired) != 6 {
			t.Fatalf("expected second sweep from preserved deferred cursor to remove Trio E (3 rows), got removed=%d remaining=%d", sEdge2.Removed, len(sEdge2.Manifest.Retired))
		}
		// Also verify a partial physical trio where 2 legs are absent in an existing dir
		// and 1 leg's parent directory is missing (history-missing/) is skipped cleanly
		// without failing or polluting requiredParents.
		trioMissingParent := []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 5, ToTxNum: 5, Path: "history-d/state-domain-change-5-5.seg", Size: 8, Checksum: checksumBytes([]byte("mp-s"))},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 5, ToTxNum: 5, Path: "history-d/state-domain-change-5-5.idx", Size: 8, Checksum: checksumBytes([]byte("mp-i"))},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 5, ToTxNum: 5, Path: "history-missing/state-domain-change-5-5.kv", Size: 8, Checksum: checksumBytes([]byte("mp-k"))},
		}
		mMissingParent := NewManifestForChain(0, 0, nil, chain)
		mMissingParent.Generation = mEdge.Generation + 1
		mMissingParent.Retired = append(append([]SegmentRef(nil), trioMissingParent...), trioE...)
		sortSegments(mMissingParent.Retired)
		sMP, err := prepareRetiredMetadataSweepWithFS(ctx, dir, mMissingParent, retiredMetadataSweepCursor{}, 6, retiredMetadataOS)
		if err != nil {
			t.Fatalf("prepareRetiredMetadataSweepWithFS(missingParent): %v", err)
		}
		if sMP.Removed != 3 || len(sMP.Manifest.Retired) != 3 {
			t.Fatalf("expected missing-parent trio to stay protected while eligible trio E is removed, got removed=%d remaining=%d", sMP.Removed, len(sMP.Manifest.Retired))
		}
	})

	// R12-P1-02: Retargeting an active tier symlink during sync OR immediately
	// before unlink MUST NOT allow retired pruning to delete the newly-active file!
	t.Run("r12_p1_02_tier_retarget_during_sync_and_before_remove_protects_active", func(t *testing.T) {
		runCase := func(t *testing.T, retargetInSync bool) {
			dir := t.TempDir()
			ext1 := t.TempDir()
			ext2 := t.TempDir()
			if err := os.Symlink(ext1, filepath.Join(dir, "tierA")); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			if err := os.Symlink(ext2, filepath.Join(dir, "tierB")); err != nil {
				t.Fatal(err)
			}
			owner := coldBuilderOwner(0xD2)
			entries := []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r13-tier-retarget-shared")}}
			activeRef, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 1, Path: "tierA/shared.json",
			}, entries)
			if err != nil {
				t.Fatal(err)
			}
			retiredRef, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 1, Path: "tierB/shared.json",
			}, entries)
			if err != nil {
				t.Fatal(err)
			}
			m := NewManifest(1, 1, []SegmentRef{activeRef})
			m.Retired = []SegmentRef{retiredRef}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			var retargetErr error
			retargetTierA := func() {
				if err := os.Remove(filepath.Join(dir, "tierA")); err != nil {
					retargetErr = err
					return
				}
				if err := os.Symlink(ext2, filepath.Join(dir, "tierA")); err != nil {
					retargetErr = err
				}
			}
			retargeted := false
			syncFn := func(d string) error {
				if retargetInSync && !retargeted && canonicalSnapshotPath(d) == canonicalSnapshotPath(dir) {
					retargeted = true
					retargetTierA()
				}
				return syncSnapshotDir(d)
			}
			prevHook := testBeforeRetiredPruneRemoveHook
			if !retargetInSync {
				testBeforeRetiredPruneRemoveHook = func(_, _ string) {
					if !retargeted {
						retargeted = true
						retargetTierA()
					}
				}
			}
			defer func() { testBeforeRetiredPruneRemoveHook = prevHook }()

			res, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, syncFn)
			if err != nil {
				t.Fatalf("pruneRetiredSegmentFiles (retargetInSync=%v): %v", retargetInSync, err)
			}
			if !retargeted || retargetErr != nil {
				t.Fatalf("expected tierA retarget to succeed: retargeted=%v err=%v", retargeted, retargetErr)
			}
			if res.FilesDeleted != 0 {
				t.Fatalf("retargetInSync=%v deleted newly-active file! res=%+v", retargetInSync, res)
			}
			if !retargetInSync && !res.DeferredForReaders {
				t.Fatalf("expected post-map retarget to defer deletion, got res=%+v", res)
			}
			if _, statErr := os.Stat(filepath.Join(ext2, "shared.json")); statErr != nil {
				t.Fatalf("newly-active file ext2/shared.json was deleted: %v", statErr)
			}
		}
		t.Run("during_sync", func(t *testing.T) { runCase(t, true) })
		t.Run("before_remove", func(t *testing.T) { runCase(t, false) })
	})

	// R12-P1-03: Manifest verification, latest-binary verification, and
	// OpenLatestSegment MUST fail closed on leaf symlinks, unresolvable tiers,
	// and mid-hash file replacement!
	t.Run("r12_p1_03_strict_manifest_verify_binary_verify_and_open_latest_leaf_symlink", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xD3)
		if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
			t.Fatal(err)
		}
		// (a) Real binary latest segment (.seg, NOT .bin JSON!) leaf symlink rejected by
		// OpenLatestSegment, checkLatestBinarySegmentContext, AND checkSegmentFileMetadataContext!
		binRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 1, Path: "latest/real.seg",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r13-binary-leaf")}})
		if err != nil {
			t.Fatal(err)
		}
		if !isLatestBinarySegmentPath(binRef.Path) {
			t.Fatalf("expected binary latest .seg path, got %q", binRef.Path)
		}
		realAbs := filepath.Join(dir, binRef.Path)
		rawBin, err := os.ReadFile(realAbs)
		if err != nil {
			t.Fatal(err)
		}
		if len(rawBin) < len(latestBinarySegmentMagic) || !bytes.Equal(rawBin[:len(latestBinarySegmentMagic)], latestBinarySegmentMagic[:]) {
			t.Fatalf("expected real binary latest segment magic %x, got %x", latestBinarySegmentMagic, rawBin[:min(len(rawBin), 8)])
		}
		if err := os.Symlink(realAbs, filepath.Join(dir, "latest", "link.seg")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		symBinRef := binRef
		symBinRef.Path = "latest/link.seg"
		if _, err := OpenLatestSegment(dir, symBinRef); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected OpenLatestSegment to reject binary .seg leaf symlink, got: %v", err)
		}
		if err := checkLatestBinarySegmentContext(ctx, dir, symBinRef); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected checkLatestBinarySegmentContext to reject binary .seg leaf symlink, got: %v", err)
		}
		if err := checkSegmentFileMetadataContext(ctx, dir, symBinRef, true); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected checkSegmentFileMetadataContext to reject leaf symlink (not swallow error), got: %v", err)
		}

		// (b) Mid-hash replacement on latestBinaryFileMetadataContext / verifyLatestBinaryFileRefContext MUST return error!
		prevHook := testDuringImmutableFileHashHook
		replaced := false
		testDuringImmutableFileHashHook = func(abs string) {
			if !replaced && canonicalSnapshotPath(abs) == canonicalSnapshotPath(realAbs) {
				replaced = true
				repl := filepath.Join(dir, ".repl-bin.tmp")
				_ = os.WriteFile(repl, rawBin, 0o644)
				_ = os.Rename(repl, realAbs)
			}
		}
		err = verifyLatestBinaryFileRefContext(ctx, realAbs, binRef)
		testDuringImmutableFileHashHook = prevHook
		if err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("expected verifyLatestBinaryFileRefContext to fail on mid-hash replacement, got: %v", err)
		}

		// (c) Mid-hash replacement on checkSegmentFileMetadataContext MUST fail closed!
		replaced = false
		testDuringImmutableFileHashHook = func(abs string) {
			if !replaced && canonicalSnapshotPath(abs) == canonicalSnapshotPath(realAbs) {
				replaced = true
				repl := filepath.Join(dir, ".repl-meta.tmp")
				_ = os.WriteFile(repl, rawBin, 0o644)
				_ = os.Rename(repl, realAbs)
			}
		}
		err = checkSegmentFileMetadataContext(ctx, dir, binRef, true)
		testDuringImmutableFileHashHook = prevHook
		if err == nil || (!strings.Contains(err.Error(), "replaced") && !strings.Contains(err.Error(), "changed")) {
			t.Fatalf("expected checkSegmentFileMetadataContext to fail on mid-hash replacement, got: %v", err)
		}
	})

	// R12-P1-04: Publication verification MUST reject tier symlink retargeting
	// occurring during hashing OR during directory sync before manifest commit!
	t.Run("r12_p1_04_publication_tier_retarget_during_hash_and_sync_rejected", func(t *testing.T) {
		for _, phase := range []string{"during_hash", "during_sync"} {
			t.Run(phase, func(t *testing.T) {
				dir := t.TempDir()
				ext1 := t.TempDir()
				ext2 := t.TempDir()
				if err := os.Symlink(ext1, filepath.Join(dir, "tier")); err != nil {
					t.Skipf("symlink unsupported: %v", err)
				}
				payload := []byte("r13-tier-pub-auth-good")
				if err := os.WriteFile(filepath.Join(ext1, "seg.bin"), payload, 0o644); err != nil {
					t.Fatal(err)
				}
				// ext2 has different bytes!
				if err := os.WriteFile(filepath.Join(ext2, "seg.bin"), []byte("r13-tier-pub-auth-BAD!"), 0o644); err != nil {
					t.Fatal(err)
				}
				ref := SegmentRef{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: 1, ToTxNum: 1, Path: "tier/seg.bin",
					Size: uint64(len(payload)), Checksum: checksumBytes(payload),
				}
				retarget := func() {
					_ = os.Remove(filepath.Join(dir, "tier"))
					_ = os.Symlink(ext2, filepath.Join(dir, "tier"))
				}
				retargeted := false
				prevHashHook := testDuringImmutableFileHashHook
				syncFn := syncSnapshotDir
				if phase == "during_hash" {
					testDuringImmutableFileHashHook = func(_ string) {
						if !retargeted {
							retargeted = true
							retarget()
						}
					}
				} else {
					syncFn = func(d string) error {
						if !retargeted {
							retargeted = true
							retarget()
						}
						return syncSnapshotDir(d)
					}
				}
				err := verifyAndSyncPhysicalSegmentRefsWithSync(dir, []SegmentRef{ref}, syncFn)
				testDuringImmutableFileHashHook = prevHashHook
				if !errors.Is(err, errPendingOutputPhysicalCheck) {
					t.Fatalf("%s: expected errPendingOutputPhysicalCheck on tier retarget, got: %v", phase, err)
				}
			})
		}
	})

	// R12-P1-05: Event-stage reconciliation MUST re-verify event source refs if
	// the live on-disk manifest was replaced with different event refs under lock!
	t.Run("r12_p1_05_event_stage_reconcile_rejects_unverified_same_epoch_replacement", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryChainDB()
		defer db.Close()
		hashes := make(map[uint64]common.Hash, 20)
		for b := uint64(1); b <= 20; b++ {
			hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 20, hashes[20]); err != nil {
			t.Fatal(err)
		}
		// Caller manifest covers [1,20] with CANONICAL SourceBlockHash.
		callerM := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 20, Path: "log/ev-1-20.seg", SourceBlockHash: hashes[20].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 20, Path: "log/ev-1-20.idx"},
		})
		// Live on-disk same-epoch replacement covers [1,5] with NONCANONICAL SourceBlockHash!
		badHash := common.Hash{0xFA, 0xCE}
		badLiveM := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.seg", SourceBlockHash: badHash.Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.idx"},
		})
		if err := PublishManifest(dir, badLiveM); err != nil {
			t.Fatal(err)
		}
		chain := &coldBuilderChain{db: db, solidified: 20, canonicalHashes: hashes}
		runner := NewRunner(chain, Config{
			Dir:                         dir,
			Enabled:                     true,
			BuildEventLogs:              true,
			EventLogIndependentFrontier: true,
		})
		if err := runner.reconcileEventLogBuildStageWithHint(callerM, false, 0); err == nil || !strings.Contains(err.Error(), "does not match canonical hash") {
			t.Fatalf("expected reconcileEventLogBuildStageWithHint to reject noncanonical replacement manifest, got: %v", err)
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || exists {
			t.Fatalf("expected noncanonical replacement manifest NOT to persist StageSnapshotEventLogBuild, got row=%+v exists=%v err=%v", row, exists, err)
		}
		// Positive control: canonical replacement [1,5] DOES persist block 5!
		goodLiveM := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.seg", SourceBlockHash: hashes[5].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.idx"},
		})
		goodLiveM.Generation = 2
		if err := PublishManifest(dir, goodLiveM); err != nil {
			t.Fatal(err)
		}
		if err := runner.reconcileEventLogBuildStageWithHint(callerM, false, 0); err != nil {
			t.Fatalf("reconcileEventLogBuildStageWithHint canonical replacement: %v", err)
		}
		row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild)
		if err != nil || !exists || row.BlockNum != 5 || row.BlockHash != hashes[5] {
			t.Fatalf("expected canonical replacement StageSnapshotEventLogBuild=5, got row=%+v exists=%v err=%v", row, exists, err)
		}
	})

	// R12-P2-01: Ordinary refs and complete staged trios share ONE removal budget
	// (never exceeding limit, e.g. 1023 ordinary + 1 staged trio leg <= 1024, and
	// 683 ordinary + 341 staged trio legs <= 1024), and ineligible trio probing is bounded.
	t.Run("r12_p2_01_staged_gc_shared_budget_and_probe_bound", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
			t.Fatal(err)
		}
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xD4}).Hex()}
		var retired []SegmentRef
		// 1023 absent ordinary refs (sort before "history/"? "a-ord/" sorts first!)
		if err := os.MkdirAll(filepath.Join(dir, "a-ord"), 0o755); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 1023; i++ {
			retired = append(retired, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1),
				Path: fmt.Sprintf("a-ord/ord-%04d.json", i), Size: 8,
				Checksum: checksumBytes([]byte(fmt.Sprintf("ord-%d", i))),
			})
		}
		// Plus 2 absent staged trios (6 refs) with registered binary history stems sorting after "a-ord/"!
		for i := 1; i <= 2; i++ {
			stem := fmt.Sprintf("history/state-domain-change-%04d-%04d", i, i)
			retired = append(retired,
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".seg", Size: 8, Checksum: checksumBytes([]byte(stem + ".seg"))},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".idx", Size: 8, Checksum: checksumBytes([]byte(stem + ".idx"))},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".kv", Size: 8, Checksum: checksumBytes([]byte(stem + ".kv"))},
			)
		}
		m := NewManifestForChain(0, 0, nil, chain)
		m.Generation = 2
		m.Retired = retired
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xD4}, NetworkID: 1,
			SourceID: [32]byte{73}, TargetID: [32]byte{74},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// Sweep 1 (limit=1024): MUST remove 1023 ordinary refs (<= 1024, NOT 1026!), deferring the staged trios!
		loadedM1, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		s1, err := prepareRetiredMetadataSweepWithFS(ctx, dir, loadedM1, retiredMetadataSweepCursor{}, 1024, retiredMetadataOS)
		if err != nil {
			t.Fatalf("mixed sweep 1 failed: %v", err)
		}
		if s1.Removed > 1024 || s1.Removed != 1023 || len(s1.Manifest.Retired) != 6 {
			t.Fatalf("expected sweep 1 to obey shared 1024 budget (removed=1023, remaining=6), got removed=%d remaining=%d", s1.Removed, len(s1.Manifest.Retired))
		}
		s1.Manifest.Generation = loadedM1.Generation + 1
		if err := PublishManifest(dir, s1.Manifest); err != nil {
			t.Fatalf("publish mixed sweep 1: %v", err)
		}
		// Sweep 2 finishes the 2 deferred staged trios cleanly!
		s2, err := prepareRetiredMetadataSweepWithFS(ctx, dir, s1.Manifest, s1.Next, 1024, retiredMetadataOS)
		if err != nil {
			t.Fatalf("mixed sweep 2 failed: %v", err)
		}
		if s2.Removed != 6 || len(s2.Manifest.Retired) != 0 {
			t.Fatalf("expected sweep 2 to remove remaining 6 staged refs, got removed=%d remaining=%d", s2.Removed, len(s2.Manifest.Retired))
		}
		s2.Manifest.Generation = s1.Manifest.Generation + 1
		if err := PublishManifest(dir, s2.Manifest); err != nil {
			t.Fatalf("publish mixed sweep 2: %v", err)
		}
	})

	// R12-P2-02: Interrupted multi-trio V7 migration (post-rename sync failure on
	// trio #1 leaving bound.ready=false) MUST reconcile staging BEFORE migrating trio #2!
	t.Run("r12_p2_02_multi_trio_v7_migration_recovers_unready_staging_before_second_trio", func(t *testing.T) {
		dir := t.TempDir()
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xD5}).Hex(), ForkConfigHash: "sha256:" + strings.TrimPrefix((common.Hash{0xD6}).Hex(), "0x")}
		makeTrio := func(bucketIdx uint64, stem string) ([]SegmentRef, []rawdb.HistoryStagingBlockProof) {
			base := 1024 * (bucketIdx + 1)
			blocks := make([]rawdb.HistoryStagingBlockProof, rawdb.StateHistoryChunkBucketBlocks)
			ranges := make([]*rawdb.StateTxRange, len(blocks))
			for i := range blocks {
				b := base + uint64(i)
				hash := common.Hash{byte(i), byte(i >> 8), byte(0xD5 + bucketIdx)}
				blocks[i] = rawdb.HistoryStagingBlockProof{Number: b, Hash: hash, BeginTxNum: b, EndTxNum: b}
				ranges[i] = &rawdb.StateTxRange{BlockNum: b, BlockHash: hash, BeginTxNum: b, EndTxNum: b}
			}
			ch := binaryStateDomainChange(base, base, 1, fmt.Sprintf("r13-v7-multi-%d", bucketIdx))
			ch.BlockHash = blocks[0].Hash
			h, idx, acc, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
				FromTxNum: base, ToTxNum: base + uint64(len(blocks)) - 1,
				Path: stem,
			}, []*rawdb.StateDomainChange{ch}, ranges)
			if err != nil {
				t.Fatal(err)
			}
			return []SegmentRef{h, idx, acc}, blocks
		}
		trio1, blocks1 := makeTrio(0, "history/state-domain-change-1024-2047.seg")
		trio2, blocks2 := makeTrio(1, "history/state-domain-change-2048-3071.seg")
		mOrig := NewManifestForChain(1024, 3071, append(append([]SegmentRef(nil), trio1...), trio2...), chain)
		mOrig.Generation = 2
		if err := PublishManifest(dir, mOrig); err != nil {
			t.Fatal(err)
		}

		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xD5}, NetworkID: 1,
			SourceID: [32]byte{75}, TargetID: [32]byte{76},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := staging.InitializeOfflineSourceRoutes(ctx, 1, 1, 2); err != nil {
			t.Fatal(err)
		}
		for _, blocks := range [][]rawdb.HistoryStagingBlockProof{blocks1, blocks2} {
			for _, bp := range blocks {
				if err := rawdb.WriteStateTxRange(hot, bp.Number, bp.Hash, bp.BeginTxNum, bp.EndTxNum); err != nil {
					t.Fatal(err)
				}
			}
		}
		for i, blocks := range [][]rawdb.HistoryStagingBlockProof{blocks1, blocks2} {
			needed := make([]bool, len(blocks))
			for j := range needed {
				needed[j] = true
			}
			spans, err := BuildHistoryStagingColdSpans(ctx, dir, mOrig, blocks, needed)
			if err != nil || len(spans) != 1 {
				t.Fatalf("BuildHistoryStagingColdSpans %d: len=%d err=%v", i+1, len(spans), err)
			}
			b := rawdb.HistoryStagingColdBinding{
				Version: rawdb.HistoryStagingFormatVersion, Bucket: uint64(i + 1), Epoch: 1, BindingEpoch: 1,
				ManifestEpoch: mOrig.Generation, Spans: spans,
			}
			if err := staging.CertifyColdRange(ctx, b, func() error {
				return VerifyHistoryStagingColdBinding(ctx, dir, mOrig, b, blocks)
			}); err != nil {
				t.Fatalf("CertifyColdRange %d: %v", i+1, err)
			}
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })

		// Run 1: fail post-rename manifest root dir sync on trio #1 -> bound.ready becomes false!
		errRootSync := errors.New("injected root sync failure on trio #1")
		dirCanon := canonicalSnapshotPath(dir)
		prevPost := testWriteManifestPostRenameSyncHook
		failedOnce := false
		testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
			if !failedOnce && canonicalSnapshotPath(syncTarget) == dirCanon {
				failedOnce = true
				return errRootSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx})
		testWriteManifestPostRenameSyncHook = prevPost
		if !errors.Is(err, errRootSync) {
			t.Fatalf("expected run 1 to fail on trio #1 root sync, got: %v", err)
		}
		bound, present := historyStagingRetentionFor(dir)
		if !present || bound.isReady() {
			t.Fatalf("expected bound.ready == false after post-rename sync failure on trio #1")
		}

		// Run 2: MUST reconcile staging BEFORE migrating trio #2 and finish cleanly!
		res2, err := MigrateHistoryV7(dir, HistoryV7MigrationOptions{Context: ctx})
		if err != nil {
			t.Fatalf("multi-trio MigrateHistoryV7 retry failed (remained blocked!): %v", err)
		}
		if res2.AlreadyCurrent != 1 || res2.MigratedTrios != 1 || res2.RemainingTrios != 0 {
			t.Fatalf("expected AlreadyCurrent=1 MigratedTrios=1 RemainingTrios=0, got %+v", res2)
		}
		if !bound.isReady() {
			t.Fatal("expected staging binding ready after multi-trio recovery")
		}
		// Verify exact persisted cold bindings for BOTH buckets match the migrated V7 manifest!
		finalM, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		for i, blocks := range [][]rawdb.HistoryStagingBlockProof{blocks1, blocks2} {
			bucket := uint64(i + 1)
			gotB, exists, bErr := staging.ReadColdBindingAt(1, bucket)
			if bErr != nil || !exists || len(gotB.Spans) != 1 {
				t.Fatalf("bucket %d persisted cold binding missing: exists=%v spans=%d err=%v", bucket, exists, len(gotB.Spans), bErr)
			}
			if gotB.ManifestEpoch <= mOrig.Generation || gotB.ManifestEpoch > finalM.Generation {
				t.Fatalf("bucket %d binding ManifestEpoch=%d, want in (%d, %d]", bucket, gotB.ManifestEpoch, mOrig.Generation, finalM.Generation)
			}
			if err := VerifyHistoryStagingColdBinding(ctx, dir, finalM, gotB, blocks); err != nil {
				t.Fatalf("bucket %d persisted binding failed verification against migrated manifest: %v", bucket, err)
			}
		}

		// Also verify 2 clean migrations in ONE invocation on a fresh 2-trio dir (§5.2)!
		dirClean := t.TempDir()
		mkClean := func(bucketIdx uint64, stem string) []SegmentRef {
			base := 1024 * (bucketIdx + 1)
			ranges := make([]*rawdb.StateTxRange, rawdb.StateHistoryChunkBucketBlocks)
			for i := range ranges {
				b := base + uint64(i)
				hash := common.Hash{byte(i), byte(i >> 8), byte(0xC1 + bucketIdx)}
				ranges[i] = &rawdb.StateTxRange{BlockNum: b, BlockHash: hash, BeginTxNum: b, EndTxNum: b}
			}
			ch := binaryStateDomainChange(base, base, 1, fmt.Sprintf("r15-v7-onepass-%d", bucketIdx))
			ch.BlockHash = ranges[0].BlockHash
			h, idx, acc, err := writeStateDomainChangeBinaryFilesWithAccessor(dirClean, SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
				FromTxNum: base, ToTxNum: base + uint64(len(ranges)) - 1,
				Path: stem,
			}, []*rawdb.StateDomainChange{ch}, ranges)
			if err != nil {
				t.Fatal(err)
			}
			return []SegmentRef{h, idx, acc}
		}
		ct1 := mkClean(0, "history/state-domain-change-1024-2047.seg")
		ct2 := mkClean(1, "history/state-domain-change-2048-3071.seg")
		mClean := NewManifestForChain(1024, 3071, append(append([]SegmentRef(nil), ct1...), ct2...), chain)
		if err := PublishManifest(dirClean, mClean); err != nil {
			t.Fatal(err)
		}
		resBoth, err := MigrateHistoryV7(dirClean, HistoryV7MigrationOptions{Context: ctx})
		if err != nil {
			t.Fatalf("MigrateHistoryV7(2 clean trios): %v", err)
		}
		if resBoth.MigratedTrios != 2 || resBoth.AlreadyCurrent != 0 || resBoth.RemainingTrios != 0 {
			t.Fatalf("expected 2 migrations in one invocation, got %+v", resBoth)
		}
	})

	// R12-P2-03: Event-stage recovery MUST confirm snapshot root directory
	// durability BEFORE persisting StageSnapshotEventLogBuild to DB!
	t.Run("r12_p2_03_event_stage_recovery_syncs_root_dir_before_db_write", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		h5 := writeColdBuilderCanonicalBlock(t, db, 5)
		evM := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.seg", SourceBlockHash: h5.Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.idx"},
		})
		if err := PublishManifest(dir, evM); err != nil {
			t.Fatal(err)
		}
		errSync := errors.New("injected event stage root sync failure")
		dirCanon := canonicalSnapshotPath(dir)
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == dirCanon {
				return errSync
			}
			return syncSnapshotDir(syncTarget)
		}
		err := writeEventLogBuildStageMonotonicForDir(db, dir, evM)
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errSync) {
			t.Fatalf("expected root sync error before StageSnapshotEventLogBuild write, got: %v", err)
		}
		if _, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || exists {
			t.Fatalf("StageSnapshotEventLogBuild persisted despite root sync failure: exists=%v err=%v", exists, err)
		}
		// Restore sync -> succeeds and rereads persisted row!
		if err := writeEventLogBuildStageMonotonicForDir(db, dir, evM); err != nil {
			t.Fatalf("writeEventLogBuildStageMonotonicForDir after sync restored: %v", err)
		}
		row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild)
		if err != nil || !exists || row.BlockNum != 5 || !row.HasBlockHash || row.BlockHash != h5 {
			t.Fatalf("reread StageSnapshotEventLogBuild = %+v exists=%v err=%v, want block 5", row, exists, err)
		}
	})

	// R12-P2-04: clampProgressToManifest MUST respect contiguous history coverage
	// (never crossing a 51..150 gap to advance StageSnapshotHistory / Accessor to 200)!
	t.Run("r12_p2_04_clamp_progress_respects_contiguous_history_coverage_across_gap", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()

		// Replacement manifest has complete production binary history ranges [1..50] + [151..200] (gap 51..150!)
		ch1 := binaryStateDomainChange(1, 50, 1, "r13-gap-1")
		h1, i1, a1, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 50,
			Path: "history/state-domain-change-1-50.seg",
		}, []*rawdb.StateDomainChange{ch1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ch2 := binaryStateDomainChange(2, 200, 1, "r13-gap-2")
		h2, i2, a2, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 151, ToTxNum: 200,
			Path: "history/state-domain-change-151-200.seg",
		}, []*rawdb.StateDomainChange{ch2}, nil)
		if err != nil {
			t.Fatal(err)
		}
		gappedM := NewManifest(1, 200, []SegmentRef{h1, i1, a1, h2, i2, a2})
		gappedM.Progress = &Progress{HistoryBuildTxNum: 50, AccessorBuildTxNum: 50, HotPruneTxNum: 50}
		if err := PublishManifest(dir, gappedM); err != nil {
			t.Fatal(err)
		}
		proposedM := NewManifest(1, 200, nil)
		proposedM.Progress = &Progress{HistoryBuildTxNum: 200, AccessorBuildTxNum: 200, HotPruneTxNum: 200}
		if err := writeManifestProgressStagesForManifest(db, dir, proposedM); err != nil {
			t.Fatalf("writeManifestProgressStagesForManifest(gapped): %v", err)
		}
		rowH, okH, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotHistory)
		if err != nil || !okH || rowH.BlockNum != 50 {
			t.Fatalf("expected StageSnapshotHistory clamped to contiguous 50 (not 200 across gap), got row=%+v ok=%v err=%v", rowH, okH, err)
		}
		rowA, okA, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotAccessor)
		if err != nil || !okA || rowA.BlockNum != 50 {
			t.Fatalf("expected StageSnapshotAccessor clamped to contiguous 50 (not 200 across gap), got row=%+v ok=%v err=%v", rowA, okA, err)
		}
		// Even if live.Progress itself claimed 200 on the gapped segments, clamp STILL stops at 50!
		clamped := clampProgressToManifest(&Progress{HistoryBuildTxNum: 200, AccessorBuildTxNum: 200}, &Manifest{
			VisibleTxStart: 1, VisibleTxEnd: 200, Segments: gappedM.Segments,
			Progress: &Progress{HistoryBuildTxNum: 200, AccessorBuildTxNum: 200},
		})
		if clamped.HistoryBuildTxNum != 50 || clamped.AccessorBuildTxNum != 50 {
			t.Fatalf("expected clamp to stop at contiguous 50 even with stale live.Progress=200, got %+v", clamped)
		}
	})

	// R12-P2-05: latestBuildStageSeed MUST reject a StateTxRange whose BlockHash
	// does not match the authenticated canonical stage hash!
	t.Run("r12_p2_05_latest_build_stage_seed_rejects_mismatched_block_hash_tx_range", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		owner := coldBuilderOwner(0xD5)
		if err := rawdb.WriteStateAccountLatest(db, owner, []byte("r13-p205-hash-mismatch")); err != nil {
			t.Fatal(err)
		}
		hashA := writeColdBuilderCanonicalBlock(t, db, 10)
		hashB := common.Hash{0xBB, 0x10}
		_ = seedTestMuHashHead(t, db, 10, 50, hashA)
		// Publish a valid latest manifest covering LatestStateTxNum=50!
		if _, err := NewAggregator(dir).BuildLatestContext(ctx, db, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 50}); err != nil {
			t.Fatalf("BuildLatestContext: %v", err)
		}
		// Stage and canonical block 10 have hashA; overwrite hot StateTxRange(10) with stale hashB (EndTxNum=50)!
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotLatestBuild, 10, hashA); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateTxRange(db, 10, hashB, 1, 50); err != nil {
			t.Fatal(err)
		}
		chain := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: map[uint64]common.Hash{10: hashA}}
		runner := NewRunner(chain, Config{Dir: dir, Enabled: true, LatestBuildBlocks: 1})

		blk, ok, hadStage, err := runner.latestBuildStageSeed()
		if err != nil {
			t.Fatalf("latestBuildStageSeed: %v", err)
		}
		if !hadStage || ok || blk != 0 {
			t.Fatalf("expected latestBuildStageSeed to reject mismatched-hash tx-range (hashB != hashA), got blk=%d ok=%v hadStage=%v", blk, ok, hadStage)
		}
		// Positive control: matching hashA with EndTxNum=50 IS accepted!
		if err := rawdb.WriteStateTxRange(db, 10, hashA, 1, 50); err != nil {
			t.Fatal(err)
		}
		blk, ok, hadStage, err = runner.latestBuildStageSeed()
		if err != nil || !hadStage || !ok || blk != 10 {
			t.Fatalf("expected matching hashA tx-range to be accepted, got blk=%d ok=%v hadStage=%v err=%v", blk, ok, hadStage, err)
		}

		// Independent cold-range hash mismatch case (no hot StateTxRange for block 10!) (§5.2):
		if err := rawdb.DeleteStateTxRange(db, 10); err != nil {
			t.Fatal(err)
		}
		chCold := binaryStateDomainChange(10, 50, 1, "r15-cold-txrange-mismatch")
		chCold.BlockHash = hashB
		hCold, iCold, aCold, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 1, ToTxNum: 50, Path: "history/state-domain-change-1-50.seg",
		}, []*rawdb.StateDomainChange{chCold}, []*rawdb.StateTxRange{{
			BlockNum: 10, BlockHash: hashB, BeginTxNum: 1, EndTxNum: 50,
		}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAggregator(dir).Integrate(1, 50, []SegmentRef{hCold, iCold, aCold}); err != nil {
			t.Fatal(err)
		}
		blkCold, okCold, hadStageCold, errCold := runner.latestBuildStageSeed()
		if errCold != nil {
			t.Fatalf("latestBuildStageSeed(cold mismatch): %v", errCold)
		}
		if !hadStageCold || okCold || blkCold != 0 {
			t.Fatalf("expected latestBuildStageSeed to reject cold-range mismatched hash (hashB != hashA), got blk=%d ok=%v hadStage=%v", blkCold, okCold, hadStageCold)
		}
	})

	// R12-P2-06: Standalone binary latest writer cleans up on post-rename sync
	// failure, AND an unrelated concurrent beginPendingSnapshotBuild does NOT
	// suppress standalone writer cleanup!
	t.Run("r12_p2_06_standalone_binary_latest_and_concurrent_build_cleanup", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xD6)
		errSync := errors.New("injected standalone binary post-rename sync failure")

		// (a) Standalone binary WriteLatestSegment (.seg -> writeLatestBinarySegmentInDir ->
		// writeLatestBinaryFileInDir) cleans up on post-rename sync error, retains the
		// failed dir-sync obligation until sync recovers, and drains cleanly on recovery!
		prevSync := syncSnapshotOutputDirHook
		sawBinaryWriteSync := false
		sawBinaryMagicOnDisk := false
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if strings.HasSuffix(filepath.ToSlash(syncTarget), "/latest") {
				if !sawBinaryWriteSync {
					// Independently prove writeLatestBinaryFileInDir actually executed
					// and wrote binary latest segment magic (at its content-addressed
					// latest/bin-fail-*.seg path) before post-rename sync failed!
					if dirEntries, rdErr := os.ReadDir(filepath.Join(dir, "latest")); rdErr == nil {
						for _, de := range dirEntries {
							if strings.HasPrefix(de.Name(), "bin-fail") && strings.HasSuffix(de.Name(), ".seg") {
								if raw, rErr := os.ReadFile(filepath.Join(dir, "latest", de.Name())); rErr == nil &&
									len(raw) >= len(latestBinarySegmentMagic) && bytes.Equal(raw[:len(latestBinarySegmentMagic)], latestBinarySegmentMagic[:]) {
									sawBinaryMagicOnDisk = true
								}
							}
						}
					}
				}
				sawBinaryWriteSync = true
				return errSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 1, Path: "latest/bin-fail.seg",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r13-standalone-bin")}})
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errSync) || !sawBinaryWriteSync || !sawBinaryMagicOnDisk {
			t.Fatalf("expected injected sync error after binary writer wrote latestBinarySegmentMagic, sawSync=%v sawMagic=%v err=%v", sawBinaryWriteSync, sawBinaryMagicOnDisk, err)
		}
		entries, err := os.ReadDir(filepath.Join(dir, "latest"))
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("standalone binary latest writer leaked %d file(s) after post-rename sync failure", len(entries))
		}
		// R13-P2-03: Because cleanup dir-sync also failed while errSync was injected,
		// the candidate stays queued until dir-sync recovers and drain completes!
		if got := pendingAbandonedBuiltOutputCount(dir); got != 1 {
			t.Fatalf("expected failed cleanup dir-sync to retain 1 pending dir-sync retry, got %d", got)
		}
		drainAbandonedBuiltOutputs(dir)
		if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
			t.Fatalf("expected drain after sync recovery to clear pending dir-sync retry, got %d", got)
		}

		// (b) Concurrent unrelated beginPendingSnapshotBuild MUST NOT suppress standalone
		// WriteStateDomainChangeSegment cleanup candidate tracking: while the unrelated
		// build is active, reclamation admission defers and queues the candidate; once
		// the unrelated build finishes and drain runs, the file is cleanly unlinked!
		endUnrelatedBuild := beginPendingSnapshotBuild(dir)
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if strings.HasSuffix(filepath.ToSlash(syncTarget), "/history") {
				return errSync
			}
			return syncSnapshotDir(syncTarget)
		}
		_, err = WriteStateDomainChangeSegment(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history/standalone-concurrent.json",
		}, []*rawdb.StateDomainChange{binaryStateDomainChange(1, 1, 1, "r13-hist")})
		syncSnapshotOutputDirHook = prevSync
		if !errors.Is(err, errSync) {
			endUnrelatedBuild()
			t.Fatalf("expected injected sync error on standalone history write, got: %v", err)
		}
		if got := pendingAbandonedBuiltOutputCount(dir); got != 1 {
			endUnrelatedBuild()
			t.Fatalf("expected standalone failure during unrelated build to retain 1 cleanup candidate (not silently drop!), got %d", got)
		}
		endUnrelatedBuild()
		drainAbandonedBuiltOutputs(dir)
		if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
			t.Fatalf("expected abandoned queue drained after unrelated build ended, remaining=%d", got)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "history", "standalone-concurrent.json")); !os.IsNotExist(statErr) {
			t.Fatalf("standalone file leaked after unrelated build ended and drained: statErr=%v", statErr)
		}
	})

	// R12-P2-07: Abandoned-output backpressure reserves slots for in-flight
	// pendingOutputScope creations (bounding whole-scope failure) AND enforces
	// global capacity across multiple directories!
	t.Run("r12_p2_07_abandoned_queue_bounds_whole_scope_and_global_capacity", func(t *testing.T) {
		prevDirCap := maxAbandonedOutputsPerDir
		prevTotalCap := maxAbandonedOutputsTotal
		maxAbandonedOutputsPerDir = 3
		maxAbandonedOutputsTotal = 3
		defer func() {
			maxAbandonedOutputsPerDir = prevDirCap
			maxAbandonedOutputsTotal = prevTotalCap
		}()

		dir1 := t.TempDir()
		dir2 := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir1, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dir2, "history"), 0o755); err != nil {
			t.Fatal(err)
		}

		// (a) Single pendingOutputScope installing 4 files with cap=3 fails at file #4!
		scopeCtx, releaseScope := withPendingOutputScope(ctx, dir1)
		scope := pendingOutputScopeFromContext(scopeCtx)
		for i := 0; i < 3; i++ {
			data := []byte(fmt.Sprintf("scope-file-%d", i))
			tmp := filepath.Join(dir1, fmt.Sprintf(".sc-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := installImmutableSnapshotFile(dir1, fmt.Sprintf("history/sc-%d.seg", i), tmp, uint64(len(data)), checksumBytes(data), scope); err != nil {
				abandonedBuiltOutputs.mu.Lock()
				tot, resTot := abandonedBuiltOutputs.total, abandonedBuiltOutputs.reservedTotal
				resDirs := fmt.Sprintf("%v", abandonedBuiltOutputs.reservedByDir)
				byDirs := len(abandonedBuiltOutputs.byDir)
				abandonedBuiltOutputs.mu.Unlock()
				t.Fatalf("scope file %d install failed unexpectedly (total=%d reservedTotal=%d byDirCount=%d reservedByDir=%s): %v", i, tot, resTot, byDirs, resDirs, err)
			}
		}
		data4 := []byte("scope-file-3")
		tmp4 := filepath.Join(dir1, ".sc-3.tmp")
		if err := os.WriteFile(tmp4, data4, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmp4)
		if _, err := installImmutableSnapshotFile(dir1, "history/sc-3.seg", tmp4, uint64(len(data4)), checksumBytes(data4), scope); !errors.Is(err, errAbandonedOutputQueueFull) {
			t.Fatalf("expected 4th file in scope to hit errAbandonedOutputQueueFull (cap=3), got: %v", err)
		}

		// Abandon the scope while a reader holds historyReadLeaseGate -> queued count == 3 (<= cap)!
		historyReadLeaseGate.RLock()
		readerHeld := true
		defer func() {
			if readerHeld {
				historyReadLeaseGate.RUnlock()
			}
		}()
		cands := scope.ReleaseForCleanup()
		releaseScope()
		reclaimUnreferencedBuiltOutputs(dir1, nil, cands...)
		if got := pendingAbandonedBuiltOutputCount(dir1); got != 3 {
			t.Fatalf("expected exactly 3 queued abandoned outputs in dir1, got %d", got)
		}

		// (b) Global saturation: dir2 install MUST hit errAbandonedOutputQueueFull while dir1 holds all 3 global slots!
		d2Data := []byte("dir2-global-test")
		d2Tmp := filepath.Join(dir2, ".d2.tmp")
		if err := os.WriteFile(d2Tmp, d2Data, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(d2Tmp)
		if _, err := installImmutableSnapshotFile(dir2, "history/d2.seg", d2Tmp, uint64(len(d2Data)), checksumBytes(d2Data), nil); !errors.Is(err, errAbandonedOutputQueueFull) {
			t.Fatalf("expected global saturation errAbandonedOutputQueueFull in dir2, got: %v", err)
		}

		// Release reader -> dir2 install triggers global drain of dir1 and succeeds!
		historyReadLeaseGate.RUnlock()
		readerHeld = false
		if _, err := installImmutableSnapshotFile(dir2, "history/d2.seg", d2Tmp, uint64(len(d2Data)), checksumBytes(d2Data), nil); err != nil {
			t.Fatalf("expected dir2 install to succeed after reader released and global drain cleared dir1: %v", err)
		}
		if got := pendingAbandonedBuiltOutputCount(dir1); got != 0 {
			t.Fatalf("expected global drain to clear dir1 abandoned outputs, remaining=%d", got)
		}
	})

	// R12-P2-08: Ownership LRU eviction MUST NOT drop queued abandoned candidates,
	// AND transient strict-path errors MUST stay retryable (never classified as Done)!
	t.Run("r12_p2_08_ownership_lru_eviction_and_transient_path_error_preserve_reclamation", func(t *testing.T) {
		prevOwnCap := maxOutputOwnershipPathsPerDir
		maxOutputOwnershipPathsPerDir = 4
		defer func() { maxOutputOwnershipPathsPerDir = prevOwnCap }()

		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		// (a) Abandon target file #0 behind a reader lease.
		d0 := []byte("r13-evict-target-0")
		t0 := filepath.Join(dir, ".t0.tmp")
		if err := os.WriteFile(t0, d0, 0o644); err != nil {
			t.Fatal(err)
		}
		out0, err := installImmutableSnapshotFile(dir, "history/evict-0.seg", t0, uint64(len(d0)), checksumBytes(d0), nil)
		if err != nil || !out0.Created {
			t.Fatalf("install target 0: out=%+v err=%v", out0, err)
		}
		ref0 := SegmentRef{Path: "history/evict-0.seg", Size: uint64(len(d0)), Checksum: checksumBytes(d0)}
		historyReadLeaseGate.RLock()
		reclaimUnreferencedBuiltOutcome(dir, nil, ref0, out0)
		// Now perform 8 unrelated installs to completely flush the 4-entry ownership LRU!
		for i := 1; i <= 8; i++ {
			di := []byte(fmt.Sprintf("r13-evict-churn-%d", i))
			ti := filepath.Join(dir, fmt.Sprintf(".churn-%d.tmp", i))
			if err := os.WriteFile(ti, di, 0o644); err != nil {
				historyReadLeaseGate.RUnlock()
				t.Fatal(err)
			}
			if _, err := installImmutableSnapshotFile(dir, fmt.Sprintf("history/churn-%d.seg", i), ti, uint64(len(di)), checksumBytes(di), nil); err != nil {
				historyReadLeaseGate.RUnlock()
				t.Fatalf("churn install %d: %v", i, err)
			}
		}
		historyReadLeaseGate.RUnlock()

		// Drain MUST still reclaim history/evict-0.seg via pinned ownership (NOT leak it)!
		drainAbandonedBuiltOutputs(dir)
		if pendingAbandonedBuiltOutputCount(dir) != 0 {
			t.Fatalf("expected queue drained after reader release, remaining=%d", pendingAbandonedBuiltOutputCount(dir))
		}
		if _, statErr := os.Stat(filepath.Join(dir, "history", "evict-0.seg")); !os.IsNotExist(statErr) {
			t.Fatalf("ownership LRU eviction leaked history/evict-0.seg on disk: statErr=%v", statErr)
		}

		// (b) Transient strict-path error (dangling tier symlink during inspection) MUST
		// classify as builtOutputReclaimRetry rather than Done!
		dirB := t.TempDir()
		extB := t.TempDir()
		if err := os.Symlink(extB, filepath.Join(dirB, "tier")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		dB := []byte("r13-transient-path")
		tB := filepath.Join(dirB, ".tb.tmp")
		if err := os.WriteFile(tB, dB, 0o644); err != nil {
			t.Fatal(err)
		}
		outB, err := installImmutableSnapshotFile(dirB, "tier/trans.seg", tB, uint64(len(dB)), checksumBytes(dB), nil)
		if err != nil || !outB.Created {
			t.Fatalf("install trans.seg: out=%+v err=%v", outB, err)
		}
		refB := SegmentRef{Path: "tier/trans.seg", Size: uint64(len(dB)), Checksum: checksumBytes(dB)}
		// Temporarily move extB aside so tier symlink is transiently dangling!
		extBMoved := extB + ".temporarily-offline"
		if err := os.Rename(extB, extBMoved); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := os.Stat(extBMoved); err == nil {
				_ = os.Rename(extBMoved, extB)
			}
		}()
		outcome := attemptRemoveUnreferencedBuiltOutput(dirB, nil, outB.cleanupCandidate(refB))
		if outcome != builtOutputReclaimRetry {
			t.Fatalf("expected transient dangling-tier strict-path error to return Retry, got %v", outcome)
		}
		// Restore extB -> retry cleanly removes trans.seg!
		if err := os.Rename(extBMoved, extB); err != nil {
			t.Fatal(err)
		}
		outcome2 := attemptRemoveUnreferencedBuiltOutput(dirB, nil, outB.cleanupCandidate(refB))
		if outcome2 != builtOutputReclaimDone {
			t.Fatalf("expected recovery after tier restored to return Done, got %v", outcome2)
		}
		if _, statErr := os.Stat(filepath.Join(extB, "trans.seg")); !os.IsNotExist(statErr) {
			t.Fatalf("expected trans.seg deleted after tier restored, statErr=%v", statErr)
		}
	})

	// R12-P2-09: Writer-held read lease MUST NOT wedge on a saturated abandoned
	// queue, AND batch draining Q candidates MUST index manifests ONCE (O(R+Q), not O(Q*R))!
	t.Run("r12_p2_09_writer_held_read_lease_drains_saturated_queue_and_batch_indexes_once", func(t *testing.T) {
		prevDirCap := maxAbandonedOutputsPerDir
		maxAbandonedOutputsPerDir = 8
		defer func() { maxAbandonedOutputsPerDir = prevDirCap }()

		dir := t.TempDir()
		owner := coldBuilderOwner(0xD9)
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		// Publish a real manifest with >= systemHistoryRoutingMaxNewSources (64)
		// eligible binary state history sources containing real account changes so
		// refreshAccountHistoryRoutingWithPolicyContext ACTUALLY builds, installs,
		// and publishes a real routing shard under its own read lease after draining!
		var segs []SegmentRef
		for i := 1; i <= systemHistoryRoutingMaxNewSources; i++ {
			acctChange := &rawdb.StateDomainChange{
				BlockNum:   uint64(i),
				BlockHash:  common.Hash{byte(i), byte(i >> 8)},
				TxNum:      uint64(i),
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      owner,
				Key:        owner.AccountID().Bytes(),
				PrevExists: true,
				Prev:       []byte(fmt.Sprintf("r14-acct-%d", i)),
			}
			refs := writeStorageRoutingTestSegment(t, dir, uint64(i), uint64(i), acctChange)
			segs = append(segs, refs...)
		}
		if err := PublishManifest(dir, NewManifest(1, uint64(systemHistoryRoutingMaxNewSources), segs)); err != nil {
			t.Fatal(err)
		}

		// Enqueue 8 abandoned files behind a reader lease (saturating maxAbandonedOutputsPerDir=8)!
		historyReadLeaseGate.RLock()
		abandonedPaths := make([]string, 0, 8)
		for i := 0; i < 8; i++ {
			rel := fmt.Sprintf("history/ba-%d.seg", i)
			abandonedPaths = append(abandonedPaths, rel)
			data := []byte(fmt.Sprintf("r13-batch-abandoned-%d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".ba-%d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				historyReadLeaseGate.RUnlock()
				t.Fatal(err)
			}
			out, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil)
			if err != nil || !out.Created {
				historyReadLeaseGate.RUnlock()
				t.Fatalf("install ba-%d: out=%+v err=%v", i, out, err)
			}
			reclaimUnreferencedBuiltOutcome(dir, nil, SegmentRef{Path: rel, Size: uint64(len(data)), Checksum: checksumBytes(data)}, out)
		}
		historyReadLeaseGate.RUnlock()
		if got := pendingAbandonedBuiltOutputCount(dir); got != 8 {
			t.Fatalf("expected 8 saturated abandoned outputs, got %d", got)
		}

		// (a) Calling refreshAccountHistoryRoutingWithPolicyContext (which takes
		// historyReadLeaseGate.TryRLock()) MUST drain the saturated queue cleanly,
		// unlink all 8 abandoned files, actually build & publish a routing shard
		// (built == true!), and perform bounded O(R+Q) manifest reads & dir resolutions!
		beforeReads := protectedManifestCacheProdReads.Load()
		beforeDirRes := protectedManifestCacheDirResolutions.Load()
		built, err := refreshAccountHistoryRoutingWithPolicyContext(ctx, dir, false, nil, accountRoutingRefreshLimits{baseKeys: accountRoutingNewDictionaryKeys}, defaultAccountRoutingShardPolicy())
		if err != nil {
			t.Fatalf("refreshAccountHistoryRoutingWithPolicyContext wedged/failed on saturated queue: %v", err)
		}
		if !built {
			t.Fatal("expected refreshAccountHistoryRoutingWithPolicyContext to actually build and publish an account routing shard (built == true)")
		}
		if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
			t.Fatalf("expected refresh to drain saturated queue, remaining=%d", got)
		}
		for _, rel := range abandonedPaths {
			if _, statErr := os.Stat(filepath.Join(dir, rel)); !os.IsNotExist(statErr) {
				t.Fatalf("expected abandoned file %q to be unlinked, statErr=%v", rel, statErr)
			}
		}
		afterM, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if shards := accountRoutingShards(afterM); len(shards) == 0 {
			t.Fatal("expected published manifest to contain at least 1 account routing shard")
		}
		// At most 1 read for the 8-candidate batch drain + <=1 for routing install (NOT 8+!).
		if delta := protectedManifestCacheProdReads.Load() - beforeReads; delta == 0 || delta > 2 {
			t.Fatalf("expected 1..2 manifest reads across 8-candidate drain + routing install, got %d", delta)
		}
		// Dir resolutions must stay bounded by unique dirs (not 8*len(segs) = 1536)!
		if dirDelta := protectedManifestCacheDirResolutions.Load() - beforeDirRes; dirDelta > 16 {
			t.Fatalf("expected bounded dir resolutions across 8-candidate drain + routing install (<=16), got %d", dirDelta)
		}
	})

	// R12-P2-10: Warmed ordinary directory later replaced by an intra-root symlink
	// alias (a -> b while b/file.seg is missing) MUST be detected and rejected!
	t.Run("r12_p2_10_warmed_ordinary_dir_turned_intra_root_symlink_alias_detected", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "a"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dir, "b"), 0o755); err != nil {
			t.Fatal(err)
		}
		origData := []byte("r13-original-a-file")
		if err := os.WriteFile(filepath.Join(dir, "a", "file.json"), origData, 0o644); err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 1, []SegmentRef{{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "a/file.json",
			Size: uint64(len(origData)), Checksum: checksumBytes(origData),
		}})
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		// Warm the protected manifest cache with an unrelated install, then confirm a genuine warm hit!
		warmTmp := filepath.Join(dir, ".warm-p210.tmp")
		if err := os.WriteFile(warmTmp, []byte("warm"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := installImmutableSnapshotFile(dir, "b/unrelated.json", warmTmp, 4, checksumBytes([]byte("warm")), nil); err != nil {
			t.Fatalf("warm install: %v", err)
		}
		warmTmp2 := filepath.Join(dir, ".warm-p210-hit.tmp")
		if err := os.WriteFile(warmTmp2, []byte("hit2"), 0o644); err != nil {
			t.Fatal(err)
		}
		beforeWarmProdReads := protectedManifestCacheProdReads.Load()
		if _, err := installImmutableSnapshotFile(dir, "b/unrelated-2.json", warmTmp2, 4, checksumBytes([]byte("hit2")), nil); err != nil {
			t.Fatalf("warm hit install: %v", err)
		}
		if delta := protectedManifestCacheProdReads.Load() - beforeWarmProdReads; delta != 0 {
			t.Fatalf("expected genuine warm cache hit (0 prod manifest reads), got %d", delta)
		}
		// Now replace ordinary dir `a` with an intra-root symlink `a -> b` (while b/file.json is missing)!
		if err := os.RemoveAll(filepath.Join(dir, "a")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(dir, "b"), filepath.Join(dir, "a")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		badData := []byte("r13-DIFFERENT-FORGED-b-file")
		badTmp := filepath.Join(dir, ".bad-b.tmp")
		if err := os.WriteFile(badTmp, badData, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(badTmp)
		if _, err := installImmutableSnapshotFile(dir, "b/file.json", badTmp, uint64(len(badData)), checksumBytes(badData), nil); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected installImmutableSnapshotFile to reject warmed ordinary dir `a` turned into intra-root symlink `a -> b` with symlink error, got: %v", err)
		}

		// Independent published-manifest warm cache hit + intra-root symlink detection (§5.2)!
		dirPub := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dirPub, "a"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dirPub, "b"), 0o755); err != nil {
			t.Fatal(err)
		}
		pubRef, err := WriteLatestSegment(dirPub, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "a/pub.json",
		}, []LatestEntry{{Key: coldBuilderOwner(0xDA).AccountID().Bytes(), Value: []byte("r15-pub-warm")}})
		if err != nil {
			t.Fatal(err)
		}
		chainPub := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xDA}).Hex()}
		mPub := NewManifestForChain(1, 1, []SegmentRef{pubRef}, chainPub)
		if err := PublishManifest(dirPub, mPub); err != nil {
			t.Fatal(err)
		}
		_, privPub, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(dirPub, privPub); err != nil {
			t.Fatal(err)
		}
		// Replace live production manifest with empty segments so ONLY the published manifest protects a/pub.json!
		mEmpty := NewManifestForChain(1, 1, nil, chainPub)
		mEmpty.Generation = 2
		if err := PublishManifest(dirPub, mEmpty); err != nil {
			t.Fatal(err)
		}
		pw1 := filepath.Join(dirPub, ".pw1.tmp")
		if err := os.WriteFile(pw1, []byte("pw1"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := installImmutableSnapshotFile(dirPub, "b/pw1.json", pw1, 3, checksumBytes([]byte("pw1")), nil); err != nil {
			t.Fatal(err)
		}
		pw2 := filepath.Join(dirPub, ".pw2.tmp")
		if err := os.WriteFile(pw2, []byte("pw2"), 0o644); err != nil {
			t.Fatal(err)
		}
		beforePubOps := protectedManifestCachePublishedOps.Load()
		if _, err := installImmutableSnapshotFile(dirPub, "b/pw2.json", pw2, 3, checksumBytes([]byte("pw2")), nil); err != nil {
			t.Fatal(err)
		}
		if delta := protectedManifestCachePublishedOps.Load() - beforePubOps; delta != 0 {
			t.Fatalf("expected warm published-manifest cache hit (0 published ops), got %d", delta)
		}
		if err := os.RemoveAll(filepath.Join(dirPub, "a")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(dirPub, "b"), filepath.Join(dirPub, "a")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		badPubTmp := filepath.Join(dirPub, ".bad-pub.tmp")
		if err := os.WriteFile(badPubTmp, badData, 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(badPubTmp)
		if _, err := installImmutableSnapshotFile(dirPub, "b/pub.json", badPubTmp, uint64(len(badData)), checksumBytes(badData), nil); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected warmed published manifest to detect `a -> b` intra-root symlink with symlink error, got: %v", err)
		}
	})

	// R12-P2-11: Routing retirement, orphan cleanup, and routing readers MUST use
	// strict physical-path protection so an active routing symlink cannot cause
	// deletion of the canonical routing file!
	t.Run("r12_p2_11_routing_retirement_and_orphan_cleanup_physical_protection", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xDB)
		refs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "r13-routing-sym"))
		mBase := NewManifest(1, 1, refs)
		if err := PublishManifest(dir, mBase); err != nil {
			t.Fatal(err)
		}
		routeRef, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dir, manifestLookupView(mBase), 1, accountRoutingDictionaryBudget{remaining: accountRoutingNewDictionaryKeys}, defaultAccountRoutingShardPolicy(), true)
		if err != nil || !built {
			t.Fatalf("buildAccountHistoryRoutingWithPolicy: built=%v err=%v", built, err)
		}
		// Create active leaf symlink history/current.route -> canonical route file!
		symPath := filepath.Join(dir, "history", "current.route")
		if err := os.Symlink(filepath.Join(dir, routeRef.Path), symPath); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		symRef := routeRef
		symRef.Path = "history/current.route"

		// (a) openAccountHistoryRouting MUST reject active leaf symlink!
		if _, err := openAccountHistoryRouting(ctx, dir, symRef); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected openAccountHistoryRouting to reject leaf symlink, got: %v", err)
		}

		// (b) pruneRetiredHistoryRoutingContext MUST fail closed and NEVER delete the canonical target!
		mRet := NewManifest(1, 1, append(append([]SegmentRef(nil), refs...), symRef))
		mRet.Generation = 2
		mRet.Retired = []SegmentRef{routeRef}
		if err := PublishManifest(dir, mRet); err != nil {
			t.Fatal(err)
		}
		if _, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{}); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected pruneRetiredHistoryRoutingContext to fail closed on active routing leaf symlink, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, routeRef.Path)); statErr != nil {
			t.Fatalf("pruneRetiredHistoryRoutingContext unlinked canonical routing target: %v", statErr)
		}

		// (c) CleanupOrphanRoutingFiles MUST ALSO fail closed and NEVER delete the canonical target!
		mOrph := NewManifest(1, 1, append(append([]SegmentRef(nil), refs...), symRef))
		mOrph.Generation = 3
		if err := PublishManifest(dir, mOrph); err != nil {
			t.Fatal(err)
		}
		if _, err := CleanupOrphanRoutingFiles(ctx, dir, 0); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected CleanupOrphanRoutingFiles to fail closed on active routing leaf symlink, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, routeRef.Path)); statErr != nil {
			t.Fatalf("CleanupOrphanRoutingFiles unlinked canonical routing target: %v", statErr)
		}
	})

	// R12-P2-12: Retired-file pruning and compaction cleanup MUST sync the
	// containing nested directories after unlinking files!
	t.Run("r12_p2_12_retired_prune_and_compaction_sync_unlinked_nested_dirs", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xDC)
		retRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "latest/retired-nested.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r13-nested-sync")}})
		if err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 1, nil)
		m.Retired = []SegmentRef{retRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		// (a) Retired prune syncs nested `latest/` dir after unlinking!
		var syncedDirs []string
		res, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, func(d string) error {
			syncedDirs = append(syncedDirs, canonicalSnapshotPath(d))
			return syncSnapshotDir(d)
		})
		if err != nil || res.FilesDeleted != 1 {
			t.Fatalf("pruneRetiredSegmentFiles: res=%+v err=%v", res, err)
		}
		wantLatestDir := canonicalSnapshotPath(filepath.Join(dir, "latest"))
		foundLatestSync := false
		for _, d := range syncedDirs {
			if d == wantLatestDir {
				foundLatestSync = true
				break
			}
		}
		if !foundLatestSync {
			t.Fatalf("expected retired prune to sync containing nested dir %q after unlink, synced=%v", wantLatestDir, syncedDirs)
		}

		// (b) Compaction deleteObsoleteHistoryCompactionFilesWithSync syncs nested `history/` dir after unlinking!
		obsRefs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "r13-comp-sync"))
		mComp := NewManifest(1, 1, nil)
		mComp.Generation = 2
		mComp.Retired = obsRefs
		if err := PublishManifest(dir, mComp); err != nil {
			t.Fatal(err)
		}
		syncedDirs = nil
		cand := historyCompactionCandidate{history: obsRefs[0], companions: obsRefs[1:]}
		if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{cand}, nil, func(d string) error {
			syncedDirs = append(syncedDirs, canonicalSnapshotPath(d))
			return syncSnapshotDir(d)
		}); err != nil {
			t.Fatalf("deleteObsoleteHistoryCompactionFilesWithSync: %v", err)
		}
		wantHistDir := canonicalSnapshotPath(filepath.Join(dir, "history"))
		foundHistSync := false
		for _, d := range syncedDirs {
			if d == wantHistDir {
				foundHistSync = true
				break
			}
		}
		if !foundHistSync {
			t.Fatalf("expected compaction cleanup to sync containing nested dir %q after unlink, synced=%v", wantHistDir, syncedDirs)
		}
	})
}

func TestStorage11_12_Round14_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// R13-P1-01: Batched abandoned-output reclamation MUST revalidate protected
	// production and published manifest tier bindings AFTER hashing AND AFTER
	// cache eviction immediately before os.Remove so a mid-hash or post-evict
	// tier symlink retarget (active tierA -> extB) cannot unlink extB/shared.seg.
	t.Run("r13_p1_01_abandoned_batch_revalidates_protected_tier_after_hash_and_evict", func(t *testing.T) {
		runCase := func(t *testing.T, publishedOnly bool, phase string) {
			dir := t.TempDir()
			extA := t.TempDir()
			extB := t.TempDir()
			if err := os.Symlink(extA, filepath.Join(dir, "tierA")); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			if err := os.Symlink(extB, filepath.Join(dir, "tierB")); err != nil {
				t.Fatal(err)
			}
			payload := []byte("r14-p101-shared-immutable-payload")
			cs := checksumBytes(payload)
			sz := uint64(len(payload))
			if err := os.WriteFile(filepath.Join(extA, "shared.json"), payload, 0o644); err != nil {
				t.Fatal(err)
			}
			activeRef := SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "tierA/shared.json",
				Size: sz, Checksum: cs,
			}
			if publishedOnly {
				mPub := NewManifest(1, 1, []SegmentRef{activeRef})
				mPub.Generation = 1
				raw, err := json.Marshal(mPub)
				if err != nil {
					t.Fatal(err)
				}
				pubRel, err := publishedSnapshotManifestPath(1, checksumBytes(raw))
				if err != nil {
					t.Fatal(err)
				}
				pubAbs := filepath.Join(dir, filepath.FromSlash(pubRel))
				if err := os.MkdirAll(filepath.Dir(pubAbs), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(pubAbs, raw, 0o644); err != nil {
					t.Fatal(err)
				}
				if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{activeRef})); err != nil {
					t.Fatal(err)
				}
			}

			// Install abandoned candidate at tierB/shared.json (extB/shared.json).
			tmp := filepath.Join(dir, ".abandoned-p101.tmp")
			if err := os.WriteFile(tmp, payload, 0o644); err != nil {
				t.Fatal(err)
			}
			out, err := installImmutableSnapshotFile(dir, "tierB/shared.json", tmp, sz, cs, nil)
			if err != nil || !out.Created {
				t.Fatalf("install abandoned candidate: out=%+v err=%v", out, err)
			}
			cand := out.cleanupCandidate(SegmentRef{Path: "tierB/shared.json", Size: sz, Checksum: cs})

			retargeted := false
			var retargetErr error
			retargetTierA := func() {
				if err := os.Remove(filepath.Join(dir, "tierA")); err != nil {
					retargetErr = err
					return
				}
				if err := os.Symlink(extB, filepath.Join(dir, "tierA")); err != nil {
					retargetErr = err
				}
			}
			if phase == "during_hash" {
				prevHash := testDuringImmutableFileHashHook
				testDuringImmutableFileHashHook = func(abs string) {
					if !retargeted && canonicalSnapshotPath(abs) == canonicalSnapshotPath(filepath.Join(extB, "shared.json")) {
						retargeted = true
						retargetTierA()
					}
				}
				defer func() { testDuringImmutableFileHashHook = prevHash }()
			} else {
				prevEvict := testAfterEvictBeforeRemoveHook
				testAfterEvictBeforeRemoveHook = func(_, normRel, _ string) {
					if !retargeted && normRel == "tierB/shared.json" {
						retargeted = true
						retargetTierA()
					}
				}
				defer func() { testAfterEvictBeforeRemoveHook = prevEvict }()
			}

			outcomes := attemptRemoveUnreferencedBuiltOutputsBatch(dir, nil, []builtOutputCleanupCandidate{cand})
			if !retargeted || retargetErr != nil {
				t.Fatalf("expected tierA retarget to succeed: retargeted=%v err=%v", retargeted, retargetErr)
			}
			if len(outcomes) != 1 || outcomes[0] != builtOutputReclaimRetry {
				t.Fatalf("expected builtOutputReclaimRetry on %s tierA->extB retarget, got %v", phase, outcomes)
			}
			if _, statErr := os.Stat(filepath.Join(extB, "shared.json")); statErr != nil {
				t.Fatalf("newly active file extB/shared.json was unlinked during %s: %v", phase, statErr)
			}
		}
		t.Run("prod_during_hash", func(t *testing.T) { runCase(t, false, "during_hash") })
		t.Run("prod_after_evict", func(t *testing.T) { runCase(t, false, "after_evict") })
		t.Run("published_during_hash", func(t *testing.T) { runCase(t, true, "during_hash") })
		t.Run("published_after_evict", func(t *testing.T) { runCase(t, true, "after_evict") })
	})

	// R13-P1-02: Retired pruning must carry inspected physical path & identity
	// across syncDir (preventing tierB -> extC substitution), and all deletion
	// paths must revalidate binding & identity AFTER cache eviction right before os.Remove.
	t.Run("r13_p1_02_retired_target_swap_during_sync_and_post_evict_retarget_across_delete_paths", func(t *testing.T) {
		owner := coldBuilderOwner(0xE2)
		entries := []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r14-p102-target")}}

		// (a) tierB -> extC redirect during syncDir in PruneRetiredSegmentFiles preserves extC/old.json!
		t.Run("retired_prune_target_redirect_during_sync", func(t *testing.T) {
			dir := t.TempDir()
			extB := t.TempDir()
			extC := t.TempDir()
			if err := os.Symlink(extB, filepath.Join(dir, "tierB")); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			retRef, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "tierB/old.json",
			}, entries)
			if err != nil {
				t.Fatal(err)
			}
			unrelatedPayload := []byte("UNRELATED-EXTC-DATA-DO-NOT-DELETE")
			if err := os.WriteFile(filepath.Join(extC, "old.json"), unrelatedPayload, 0o644); err != nil {
				t.Fatal(err)
			}
			m := NewManifest(1, 1, nil)
			m.Retired = []SegmentRef{retRef}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			retargeted := false
			var retargetErr error
			res, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, func(d string) error {
				if !retargeted && canonicalSnapshotPath(d) == canonicalSnapshotPath(dir) {
					retargeted = true
					if e := os.Remove(filepath.Join(dir, "tierB")); e != nil {
						retargetErr = e
					} else if e := os.Symlink(extC, filepath.Join(dir, "tierB")); e != nil {
						retargetErr = e
					}
				}
				return syncSnapshotDir(d)
			})
			if err != nil {
				t.Fatalf("pruneRetiredSegmentFiles: %v", err)
			}
			if !retargeted || retargetErr != nil {
				t.Fatalf("expected tierB->extC retarget to succeed: retargeted=%v err=%v", retargeted, retargetErr)
			}
			if res.FilesDeleted != 0 || !res.DeferredForReaders {
				t.Fatalf("expected deferred 0 deletions on tierB->extC redirect, got %+v", res)
			}
			got, readErr := os.ReadFile(filepath.Join(extC, "old.json"))
			if readErr != nil || !bytes.Equal(got, unrelatedPayload) {
				t.Fatalf("unrelated extC/old.json was damaged or deleted: err=%v got=%q", readErr, got)
			}
		})

		// (b) Post-eviction (testAfterEvictBeforeRemoveHook) retarget/swap deferred across deletion paths!
		t.Run("post_evict_retarget_retired_prune", func(t *testing.T) {
			dir := t.TempDir()
			extA := t.TempDir()
			extB := t.TempDir()
			if err := os.Symlink(extA, filepath.Join(dir, "tierA")); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			if err := os.Symlink(extB, filepath.Join(dir, "tierB")); err != nil {
				t.Fatal(err)
			}
			activeRef, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "tierA/shared.json",
			}, entries)
			if err != nil {
				t.Fatal(err)
			}
			retiredRef, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "tierB/shared.json",
			}, entries)
			if err != nil {
				t.Fatal(err)
			}
			m := NewManifest(1, 1, []SegmentRef{activeRef})
			m.Retired = []SegmentRef{retiredRef}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			retargeted := false
			var retargetErr error
			prev := testAfterEvictBeforeRemoveHook
			testAfterEvictBeforeRemoveHook = func(_, normRel, _ string) {
				if !retargeted && normRel == "tierB/shared.json" {
					retargeted = true
					if e := os.Remove(filepath.Join(dir, "tierA")); e != nil {
						retargetErr = e
					} else if e := os.Symlink(extB, filepath.Join(dir, "tierA")); e != nil {
						retargetErr = e
					}
				}
			}
			defer func() { testAfterEvictBeforeRemoveHook = prev }()
			res, err := PruneRetiredSegmentFiles(dir)
			if err != nil {
				t.Fatalf("PruneRetiredSegmentFiles: %v", err)
			}
			if !retargeted || retargetErr != nil {
				t.Fatalf("expected post-evict retarget: retargeted=%v err=%v", retargeted, retargetErr)
			}
			if res.FilesDeleted != 0 || !res.DeferredForReaders {
				t.Fatalf("expected post-evict retarget to defer deletion, got %+v", res)
			}
			if _, statErr := os.Stat(filepath.Join(extB, "shared.json")); statErr != nil {
				t.Fatalf("newly-active extB/shared.json was deleted after eviction: %v", statErr)
			}
		})

		t.Run("post_evict_swap_compactor_and_event_compactor", func(t *testing.T) {
			// History compactor deleteObsoleteHistoryCompactionFilesWithSync catches post-evict file swap!
			dir := t.TempDir()
			obsRefs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "r14-p102-comp"))
			m := NewManifest(1, 1, nil)
			m.Retired = obsRefs
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			swapped := false
			var swapErr error
			sentinel := []byte("SWAPPED-COMPACTOR-SENTINEL")
			prev := testAfterEvictBeforeRemoveHook
			testAfterEvictBeforeRemoveHook = func(_, normRel, physPath string) {
				if !swapped && normRel == obsRefs[0].Path {
					swapped = true
					tmp := filepath.Join(dir, ".swap-comp.tmp")
					if e := os.WriteFile(tmp, sentinel, 0o644); e != nil {
						swapErr = e
					} else if e := os.Rename(tmp, physPath); e != nil {
						swapErr = e
					}
				}
			}
			defer func() { testAfterEvictBeforeRemoveHook = prev }()
			cand := historyCompactionCandidate{history: obsRefs[0], companions: obsRefs[1:]}
			if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{cand}, nil, syncSnapshotDir); err != nil {
				t.Fatalf("deleteObsoleteHistoryCompactionFilesWithSync: %v", err)
			}
			if !swapped || swapErr != nil {
				t.Fatalf("expected post-evict swap: swapped=%v err=%v", swapped, swapErr)
			}
			got, readErr := os.ReadFile(filepath.Join(dir, obsRefs[0].Path))
			if readErr != nil || !bytes.Equal(got, sentinel) {
				t.Fatalf("swapped file at %q was deleted after eviction: err=%v got=%q", obsRefs[0].Path, readErr, got)
			}

			// Event-log compactor deleteObsoleteEventLogCompactionFilesWithSync catches post-evict file swap!
			evDir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(evDir, "log"), 0o755); err != nil {
				t.Fatal(err)
			}
			evBytes := []byte("r14-p102-ev-obs")
			evRel := "log/ev-1-1.seg"
			if err := os.WriteFile(filepath.Join(evDir, evRel), evBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			evRef := SegmentRef{
				Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
				FromTxNum: 1, ToTxNum: 1, Path: evRel,
				Size: uint64(len(evBytes)), Checksum: checksumBytes(evBytes),
			}
			mEv := NewManifest(1, 1, nil)
			mEv.Retired = []SegmentRef{evRef}
			if err := PublishManifest(evDir, mEv); err != nil {
				t.Fatal(err)
			}
			evSwapped := false
			var evSwapErr error
			evSentinel := []byte("SWAPPED-EVENT-SENTINEL")
			testAfterEvictBeforeRemoveHook = func(_, normRel, physPath string) {
				if !evSwapped && normRel == evRel {
					evSwapped = true
					tmp := filepath.Join(evDir, ".swap-ev.tmp")
					if e := os.WriteFile(tmp, evSentinel, 0o644); e != nil {
						evSwapErr = e
					} else if e := os.Rename(tmp, physPath); e != nil {
						evSwapErr = e
					}
				}
			}
			unlinked, err := deleteObsoleteEventLogCompactionFilesWithSync(evDir, []SegmentRef{evRef}, nil, nil, syncSnapshotDir)
			if err != nil {
				t.Fatalf("deleteObsoleteEventLogCompactionFilesWithSync: %v", err)
			}
			if !evSwapped || evSwapErr != nil {
				t.Fatalf("expected post-evict event swap: swapped=%v err=%v", evSwapped, evSwapErr)
			}
			if len(unlinked) != 0 {
				t.Fatalf("expected swapped event file not reported unlinked, got %v", unlinked)
			}
			gotEv, readErr := os.ReadFile(filepath.Join(evDir, evRel))
			if readErr != nil || !bytes.Equal(gotEv, evSentinel) {
				t.Fatalf("swapped event file was deleted after eviction: err=%v got=%q", readErr, gotEv)
			}
		})
	})

	// R13-P1-03: Retargeting a supplied root symlink (rootLink: dirA -> dirB)
	// during hashing, output sync, OR immediately before manifest rename MUST be
	// rejected across Aggregator.Integrate, FetchRemoteSnapshot,
	// PublishSignedSnapshotCatalog, and CompactEventLogs!
	t.Run("r13_p1_03_supplied_root_symlink_retarget_rejected_across_publication_paths", func(t *testing.T) {
		for _, phase := range []string{"during_hash", "during_sync", "before_rename"} {
			t.Run("aggregator_"+phase, func(t *testing.T) {
				base := t.TempDir()
				dirA := filepath.Join(base, "dirA")
				dirB := filepath.Join(base, "dirB")
				rootLink := filepath.Join(base, "current")
				if err := os.MkdirAll(filepath.Join(dirA, "latest"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(dirB, "latest"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(dirA, rootLink); err != nil {
					t.Skipf("symlink unsupported: %v", err)
				}
				owner := coldBuilderOwner(0xE3)
				ref, err := WriteLatestSegment(dirA, SegmentRef{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: 1, ToTxNum: 1, Path: "latest/root-retarget.json",
				}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r14-p103-good")}})
				if err != nil {
					t.Fatal(err)
				}
				// Force verifiedStat miss so Integrate hashes during publication!
				invalidateVerifiedSnapshotFileStat(dirA, ref.Path)

				retargeted := false
				var retargetErr error
				retargetRoot := func() {
					if e := os.Remove(rootLink); e != nil {
						retargetErr = e
						return
					}
					if e := os.Symlink(dirB, rootLink); e != nil {
						retargetErr = e
					}
				}
				switch phase {
				case "during_hash":
					prev := testDuringImmutableFileHashHook
					testDuringImmutableFileHashHook = func(abs string) {
						if !retargeted && canonicalSnapshotPath(abs) == canonicalSnapshotPath(filepath.Join(dirA, ref.Path)) {
							retargeted = true
							retargetRoot()
						}
					}
					defer func() { testDuringImmutableFileHashHook = prev }()
				case "during_sync":
					prev := syncSnapshotOutputDirHook
					syncSnapshotOutputDirHook = func(target string) error {
						if !retargeted && canonicalSnapshotPath(target) == canonicalSnapshotPath(filepath.Join(dirA, "latest")) {
							retargeted = true
							retargetRoot()
						}
						return syncSnapshotDir(target)
					}
					defer func() { syncSnapshotOutputDirHook = prev }()
				case "before_rename":
					prev := testBeforeManifestRenameHook
					testBeforeManifestRenameHook = func(_, _ string) {
						if !retargeted {
							retargeted = true
							retargetRoot()
						}
					}
					defer func() { testBeforeManifestRenameHook = prev }()
				}

				if _, err := NewAggregator(rootLink).Integrate(1, 1, []SegmentRef{ref}); err == nil {
					t.Fatalf("expected Aggregator.Integrate(%s) to fail when rootLink retargeted dirA -> dirB", phase)
				}
				if !retargeted || retargetErr != nil {
					t.Fatalf("expected rootLink retarget (%s): retargeted=%v err=%v", phase, retargeted, retargetErr)
				}
				if _, statErr := os.Stat(filepath.Join(dirB, ManifestFile)); !os.IsNotExist(statErr) {
					t.Fatalf("dirB unexpectedly received manifest.json after rootLink retarget (%s): statErr=%v", phase, statErr)
				}
				if _, statErr := os.Stat(filepath.Join(dirA, ManifestFile)); !os.IsNotExist(statErr) {
					t.Fatalf("dirA unexpectedly received manifest.json after rootLink retarget (%s): statErr=%v", phase, statErr)
				}
			})
		}

		// PublishSignedSnapshotCatalog rejects rootLink retarget right before manifest/catalog commit!
		t.Run("catalog_before_rename", func(t *testing.T) {
			base := t.TempDir()
			dirA := filepath.Join(base, "dirA")
			dirB := filepath.Join(base, "dirB")
			rootLink := filepath.Join(base, "current")
			if err := os.MkdirAll(dirA, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(dirB, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(dirA, rootLink); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xE3}).Hex()}
			m := NewManifestForChain(0, 0, nil, chain)
			if err := PublishManifest(dirA, m); err != nil {
				t.Fatal(err)
			}
			_, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			retargeted := false
			var retargetErr error
			prev := testAfterPublishImmutableManifestHook
			testAfterPublishImmutableManifestHook = func(_, _ string) {
				if !retargeted {
					retargeted = true
					if e := os.Remove(rootLink); e != nil {
						retargetErr = e
					} else if e := os.Symlink(dirB, rootLink); e != nil {
						retargetErr = e
					}
				}
			}
			defer func() { testAfterPublishImmutableManifestHook = prev }()
			if _, err := PublishSignedSnapshotCatalog(rootLink, priv); err == nil {
				t.Fatal("expected PublishSignedSnapshotCatalog to fail on rootLink retarget before rename")
			}
			if !retargeted || retargetErr != nil {
				t.Fatalf("expected catalog rootLink retarget: retargeted=%v err=%v", retargeted, retargetErr)
			}
			if _, statErr := os.Stat(filepath.Join(dirB, SnapshotCatalogFile)); !os.IsNotExist(statErr) {
				t.Fatalf("dirB unexpectedly received catalog.json: statErr=%v", statErr)
			}
		})

		// FetchRemoteSnapshot rejects rootLink retarget right before manifest rename!
		t.Run("fetch_before_rename", func(t *testing.T) {
			srcDir := t.TempDir()
			chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xE4}).Hex()}
			owner := coldBuilderOwner(0xE4)
			refs := writeStorageRoutingTestSegment(t, srcDir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "r14-fetch-root"))
			mSrc := NewManifestForChain(1, 1, refs, chain)
			if err := PublishManifest(srcDir, mSrc); err != nil {
				t.Fatal(err)
			}
			pub, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := PublishSignedSnapshotCatalog(srcDir, priv); err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.FileServer(http.Dir(srcDir)))
			defer srv.Close()

			base := t.TempDir()
			dirA := filepath.Join(base, "dirA")
			dirB := filepath.Join(base, "dirB")
			rootLink := filepath.Join(base, "current")
			if err := os.MkdirAll(dirA, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(dirB, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(dirA, rootLink); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			retargeted := false
			var retargetErr error
			prev := testBeforeManifestRenameHook
			testBeforeManifestRenameHook = func(_, _ string) {
				if !retargeted {
					retargeted = true
					if e := os.Remove(rootLink); e != nil {
						retargetErr = e
					} else if e := os.Symlink(dirB, rootLink); e != nil {
						retargetErr = e
					}
				}
			}
			defer func() { testBeforeManifestRenameHook = prev }()

			_, err = FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
				BaseURL:     srv.URL,
				Dir:         rootLink,
				Expected:    chain,
				TrustedKeys: []ed25519.PublicKey{pub},
				HTTPClient:  srv.Client(),
			})
			if err == nil {
				t.Fatal("expected FetchRemoteSnapshot to fail on rootLink retarget before manifest rename")
			}
			if !retargeted || retargetErr != nil {
				t.Fatalf("expected fetch rootLink retarget: retargeted=%v err=%v", retargeted, retargetErr)
			}
			if _, statErr := os.Stat(filepath.Join(dirB, ManifestFile)); !os.IsNotExist(statErr) {
				t.Fatalf("dirB unexpectedly received manifest.json from FetchRemoteSnapshot: statErr=%v", statErr)
			}
		})
	})

	// R13-P1-04: Delegated binary state-history verification MUST reject leaf
	// symlinks (with and without RequireChecksums), AND latest binary restore +
	// checkers MUST consume the single authenticated file descriptor (no reopen
	// TOCTOU allowing tampered entries into restoreLatestBinarySegmentToStore!).
	t.Run("r13_p1_04_binary_history_strict_open_and_latest_single_descriptor_auth", func(t *testing.T) {
		owner := coldBuilderOwner(0xE4)

		// (a) Delegated binary state-history trio leaf symlink rejected even with valid bytes!
		t.Run("binary_history_leaf_symlink_rejected", func(t *testing.T) {
			dir := t.TempDir()
			ext := t.TempDir()
			refs := writeStorageRoutingTestSegment(t, dir, 1, 1, storageRoutingTestChange(1, owner, storageRoutingTestSlot(1), "r14-p104-hist"))
			m := NewManifest(1, 1, refs)
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			var histRef, idxRef, accRef SegmentRef
			for _, r := range refs {
				switch r.Kind {
				case SegmentHistory:
					histRef = r
				case SegmentInverted:
					idxRef = r
				case SegmentAccessor:
					accRef = r
				}
			}
			// Replace .seg with a leaf symlink pointing to identical valid bytes in ext!
			segAbs := filepath.Join(dir, histRef.Path)
			rawSeg, err := os.ReadFile(segAbs)
			if err != nil {
				t.Fatal(err)
			}
			extSeg := filepath.Join(ext, filepath.Base(segAbs))
			if err := os.WriteFile(extSeg, rawSeg, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(segAbs); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(extSeg, segAbs); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			if _, err := VerifyLoadedManifestFiles(dir, m, VerifyManifestOptions{RequireChecksums: true}); err == nil || !strings.Contains(err.Error(), "symlink") {
				t.Fatalf("expected VerifyLoadedManifestFiles(RequireChecksums=true) to reject binary history .seg leaf symlink, got: %v", err)
			}
			// Even with empty checksums on history and RequireChecksums=false!
			noCSHist := histRef
			noCSHist.Checksum = ""
			noCSRefs := []SegmentRef{noCSHist, accRef}
			if idxRef.Path != "" {
				noCSIdx := idxRef
				noCSIdx.Checksum = ""
				noCSRefs = append(noCSRefs, noCSIdx)
			}
			mNoCS := NewManifest(1, 1, noCSRefs)
			if _, err := VerifyLoadedManifestFiles(dir, mNoCS, VerifyManifestOptions{RequireChecksums: false}); err == nil || !strings.Contains(err.Error(), "symlink") {
				t.Fatalf("expected VerifyLoadedManifestFiles(RequireChecksums=false) to reject binary history .seg leaf symlink, got: %v", err)
			}
			if err := checkStateDomainChangeBinarySegment(dir, noCSHist); err == nil || !strings.Contains(err.Error(), "symlink") {
				t.Fatalf("expected checkStateDomainChangeBinarySegment to reject leaf symlink, got: %v", err)
			}
		})

		// (b) Latest binary restore & checkers consume the authenticated descriptor (immune to post-auth swap)!
		t.Run("latest_binary_restore_and_checkers_consume_authenticated_fd", func(t *testing.T) {
			dir := t.TempDir()
			goodVal := []byte("AUTHENTIC-LATEST-VALUE-01")
			tamperedVal := []byte("TAMPERED!-LATEST-VALUE-99")
			if len(goodVal) != len(tamperedVal) {
				t.Fatalf("test fixture values must be same length")
			}
			goodIter := latestEntryIterator(func(emit func(LatestEntry) error) error {
				return emit(LatestEntry{Key: owner.AccountID().Bytes(), Value: goodVal})
			})
			segRef, accRef, btRef, err := writeLatestBinarySegmentWithCompanions(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "latest/account-1-1.seg",
			}, goodIter, true)
			if err != nil {
				t.Fatal(err)
			}
			// Build a same-size structurally valid tampered .seg in a separate dir!
			tamperDir := t.TempDir()
			badIter := latestEntryIterator(func(emit func(LatestEntry) error) error {
				return emit(LatestEntry{Key: owner.AccountID().Bytes(), Value: tamperedVal})
			})
			badSegRef, _, _, err := writeLatestBinarySegmentWithCompanions(tamperDir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "latest/account-1-1.seg",
			}, badIter, true)
			if err != nil {
				t.Fatal(err)
			}
			goodBytes, err := os.ReadFile(filepath.Join(dir, segRef.Path))
			if err != nil {
				t.Fatal(err)
			}
			badBytes, err := os.ReadFile(filepath.Join(tamperDir, badSegRef.Path))
			if err != nil {
				t.Fatal(err)
			}
			if len(goodBytes) != len(badBytes) {
				t.Fatalf("expected identical physical size for swap test: good=%d bad=%d", len(goodBytes), len(badBytes))
			}

			segPhys := canonicalSnapshotPath(filepath.Join(dir, segRef.Path))
			swapped := false
			var swapErr error
			prevHook := testAfterLatestBinaryAuthHook
			testAfterLatestBinaryAuthHook = func(physPath string) {
				if !swapped && canonicalSnapshotPath(physPath) == segPhys {
					swapped = true
					tmp := filepath.Join(dir, ".tamper-swap.tmp")
					if wErr := os.WriteFile(tmp, badBytes, 0o644); wErr != nil {
						swapErr = wErr
					} else if rErr := os.Rename(tmp, filepath.Join(dir, segRef.Path)); rErr != nil {
						swapErr = rErr
					}
				}
			}
			defer func() { testAfterLatestBinaryAuthHook = prevHook }()

			restoreDB := rawdb.NewMemoryDatabase()
			defer restoreDB.Close()
			err = restoreLatestBinarySegmentToStore(dir, segRef, newRawDBLatestHotRestoreStore(restoreDB))
			if !swapped || swapErr != nil {
				t.Fatalf("expected testAfterLatestBinaryAuthHook to swap file cleanly: swapped=%v err=%v", swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected restoreLatestBinarySegmentToStore to fail closed on post-auth path swap")
			}
			// Crucial single-descriptor invariant: even for entries written before the final
			// binding check, NOT A SINGLE tampered byte was ever read from the replacement file!
			gotVal, gotOK, readErr := rawdb.ReadStateAccountLatest(restoreDB, owner)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if gotOK && bytes.Equal(gotVal, tamperedVal) {
				t.Fatal("TAMPERED replacement bytes leaked into restoreLatestBinarySegmentToStore!")
			}
			if gotOK && !bytes.Equal(gotVal, goodVal) {
				t.Fatalf("unexpected value in restoreDB: %q", gotVal)
			}

			// Restore authentic bytes and verify checkLatestBinarySegmentContext +
			// verifyManifestLatestBinarySidecarSet ALSO fail closed on post-auth swap!
			if err := os.WriteFile(filepath.Join(dir, segRef.Path), goodBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			swapped = false
			if err := checkLatestBinarySegmentContext(ctx, dir, segRef); err == nil || !swapped {
				t.Fatalf("expected checkLatestBinarySegmentContext to fail on post-auth swap (swapped=%v), got: %v", swapped, err)
			}
			if err := os.WriteFile(filepath.Join(dir, segRef.Path), goodBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			mSide := NewManifest(1, 1, []SegmentRef{segRef, accRef, btRef})
			cfg, ok := DefaultDomainRegistry().ConfigForRef(segRef)
			if !ok {
				t.Fatal("missing account latest domain config")
			}
			swapped = false
			if err := verifyManifestLatestBinarySidecarSet(ctx, dir, mSide, cfg, segRef); err == nil || !swapped {
				t.Fatalf("expected verifyManifestLatestBinarySidecarSet to fail on post-auth swap (swapped=%v), got: %v", swapped, err)
			}
		})
	})

	// R13-P1-05: Clipped-index event payload [1..20] paired with index [1..5]
	// (joint frontier = 5) MUST be retained in both sameEventLogRefsUpTo and
	// verifyManifestEventSourceRefsWithPolicy so a non-canonical [1..20] payload
	// can NEVER persist StageSnapshotEventLogBuild at block 5!
	t.Run("r13_p1_05_clipped_index_event_payload_authenticated_beyond_frontier", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryChainDB()
		defer db.Close()
		hashes := make(map[uint64]common.Hash, 20)
		for b := uint64(1); b <= 20; b++ {
			hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 20, hashes[20]); err != nil {
			t.Fatal(err)
		}
		badHash20 := common.Hash{0xBA, 0xD2, 0x00}
		mGood := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 20, Path: "log/ev-1-20-good.seg", SourceBlockHash: hashes[20].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.idx"},
		})
		mBad := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 20, Path: "log/ev-1-20-bad.seg", SourceBlockHash: badHash20.Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.idx"},
		})
		if sameEventLogRefsUpTo(mGood, mBad, 5) {
			t.Fatal("expected sameEventLogRefsUpTo(..., 5) to detect differing intersecting [1..20] payloads!")
		}
		chain := &coldBuilderChain{db: db, solidified: 20, canonicalHashes: hashes}
		policy := eventCanonicalScopePolicy{
			verify:              canonicalEventLogTerminalVerifier(chain, 20),
			legacyStateBoundary: newLazyLegacyEventStateBoundary(chain, 20),
		}
		okBad, err := verifyManifestEventSourceRefsWithPolicy(mBad, 1, 5, policy)
		if err == nil && okBad {
			t.Fatal("expected verifyManifestEventSourceRefsWithPolicy(mBad, 1, 5) to reject bad [1..20] payload intersecting [1..5]!")
		}
		if err != nil && !strings.Contains(err.Error(), "does not match canonical hash") {
			t.Fatalf("unexpected error from verifyManifestEventSourceRefsWithPolicy(mBad): %v", err)
		}
		validateFn := func(live *Manifest, targetBlock uint64) (bool, error) {
			return verifyManifestEventSourceRefsWithPolicy(live, 1, targetBlock, policy)
		}
		mCallerGood20 := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 20, Path: "log/ev-1-20-good.seg", SourceBlockHash: hashes[20].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 20, Path: "log/ev-1-20.idx"},
		})
		if err := PublishManifest(dir, mBad); err != nil {
			t.Fatal(err)
		}
		if err := writeEventLogBuildStageUpToMonotonicForDirValidated(db, dir, mCallerGood20, 20, validateFn); err == nil {
			t.Fatal("expected writeEventLogBuildStageUpToMonotonicForDirValidated(caller=mCallerGood20, live=mBad) to fail on bad [1..20] replacement payload")
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || exists {
			t.Fatalf("expected bad [1..20] payload with [1..5] index NOT to persist stage 5, got row=%+v exists=%v err=%v", row, exists, err)
		}
		// Positive control: valid terminal hash at block 20 DOES persist block 5!
		mGood.Generation = 2
		if err := PublishManifest(dir, mGood); err != nil {
			t.Fatal(err)
		}
		if err := writeEventLogBuildStageUpToMonotonicForDirValidated(db, dir, mCallerGood20, 20, validateFn); err != nil {
			t.Fatalf("writeEventLogBuildStageUpToMonotonicForDirValidated(caller=mCallerGood20, live=mGood): %v", err)
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 5 {
			t.Fatalf("expected valid [1..20] payload + [1..5] index to persist stage 5, got row=%+v exists=%v err=%v", row, exists, err)
		}
	})

	// R13-P1-06: Verified-prefix optimization MUST be bound to exact supporting
	// refs (invalidated when a replacement manifest swaps [1..5] to a bad prefix),
	// AND same-generation manifest replacement in OnePass MUST still sync root dir!
	t.Run("r13_p1_06_verified_prefix_invalidated_on_replacement_and_same_gen_dir_sync", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryChainDB()
		defer db.Close()
		hashes := make(map[uint64]common.Hash, 10)
		for b := uint64(1); b <= 10; b++ {
			hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 10, hashes[10]); err != nil {
			t.Fatal(err)
		}
		goodPrefix := []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-good.seg", SourceBlockHash: hashes[5].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-good.idx"},
		}
		badPrefix := []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-bad.seg", SourceBlockHash: (common.Hash{0xFA, 0x05}).Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-bad.idx"},
		}
		tail6_10 := []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.seg", SourceBlockHash: hashes[10].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.idx"},
		}
		chain := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: hashes}
		runner := NewRunner(chain, Config{
			Dir:                         dir,
			Enabled:                     true,
			BuildEventLogs:              true,
			EventLogIndependentFrontier: true,
		})
		// Step 1: Authenticate & persist valid [1..5] -> records verified prefix refs for block 5.
		m1 := NewManifest(0, 0, goodPrefix)
		if err := PublishManifest(dir, m1); err != nil {
			t.Fatal(err)
		}
		if err := runner.reconcileEventLogBuildStageWithHint(m1, false, 0); err != nil {
			t.Fatalf("initial reconcile [1..5]: %v", err)
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 5 {
			t.Fatalf("expected stage 5 after valid [1..5], got row=%+v exists=%v err=%v", row, exists, err)
		}

		// Step 2: Replacement manifest has badPrefix [1..5] + valid tail [6..10] (simulating
		// reconcileIntegrateBaseManifest adopting a replaced [1..5] prefix!). Passing hint=5
		// MUST NOT skip authenticating [1..5] because supporting refs changed!
		mReplaced := NewManifest(0, 0, append(append([]SegmentRef(nil), badPrefix...), tail6_10...))
		mReplaced.Generation = 2
		if err := PublishManifest(dir, mReplaced); err != nil {
			t.Fatal(err)
		}
		if err := runner.reconcileEventLogBuildStageWithHint(mReplaced, false, 5); err == nil {
			t.Fatal("expected reconcileEventLogBuildStageWithHint to discard stale verifiedPrefix=5 and reject replaced bad [1..5] prefix!")
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 5 {
			t.Fatalf("stage unexpectedly advanced past 5 on bad replaced prefix: row=%+v exists=%v err=%v", row, exists, err)
		}

		// Step 3: Positive control — UNCHANGED valid prefix [1..5] + valid tail [6..10]
		// DOES reuse verifiedPrefix=5 and advances stage to 10!
		mGood10 := NewManifest(0, 0, append(append([]SegmentRef(nil), goodPrefix...), tail6_10...))
		mGood10.Generation = 3
		if err := PublishManifest(dir, mGood10); err != nil {
			t.Fatal(err)
		}
		if !runner.matchesVerifiedEventLogPrefix(mGood10, 5) {
			t.Fatal("expected unchanged supporting prefix [1..5] to match cached verifiedEventLogPrefix")
		}
		if err := runner.reconcileEventLogBuildStageWithHint(mGood10, false, 5); err != nil {
			t.Fatalf("reconcile valid [1..10] with matching prefix hint: %v", err)
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 10 {
			t.Fatalf("expected stage 10 after valid [1..10], got row=%+v exists=%v err=%v", row, exists, err)
		}
	})

	// R13-P2-01: Hard removal budget NEVER exceeded even on first selected
	// oversized duplicate trio (1,023 .seg + 1 .idx + 1 .kv = 1,025 with limit=1024),
	// on limit < 3, or on mixed 683 ordinary + 341 staged trios (plus probe bound)!
	t.Run("r13_p2_01_hard_sweep_budget_oversized_duplicate_trio_and_683_341_probe_bound", func(t *testing.T) {
		bindStaging := func(t *testing.T, dir string, genByte byte) {
			stageRoot := t.TempDir()
			hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = hot.Close() })
			stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = stage.Close() })
			staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
				Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{genByte}, NetworkID: 1,
				SourceID: [32]byte{genByte, 1}, TargetID: [32]byte{genByte, 2},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := staging.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { historyStagingRetention.Delete(historyStagingRetentionKey(dir)) })
		}

		// (a) 1,023 duplicate .seg + 1 .idx + 1 .kv = 1,025 rows with limit=1024!
		t.Run("oversized_duplicate_1025_trio", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			bindStaging(t, dir, 0xE5)
			segRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.seg", Size: 8, Checksum: checksumBytes([]byte("dup-seg"))}
			idxRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.idx", Size: 8, Checksum: checksumBytes([]byte("dup-idx"))}
			accRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.kv", Size: 8, Checksum: checksumBytes([]byte("dup-kv"))}
			retired := make([]SegmentRef, 0, 1025)
			for i := 0; i < 1023; i++ {
				retired = append(retired, segRef)
			}
			retired = append(retired, idxRef, accRef)
			m := NewManifestForChain(0, 0, nil, ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xE5}).Hex()})
			m.Retired = retired
			sortSegments(m.Retired)

			// Pass 1: sheds 1,022 duplicate .seg copies (<= 1024), preserving complete 3-leg trio!
			s1, err := prepareRetiredMetadataSweepWithFS(ctx, dir, m, retiredMetadataSweepCursor{}, 1024, retiredMetadataOS)
			if err != nil {
				t.Fatalf("sweep 1: %v", err)
			}
			if s1.Removed > 1024 || s1.Removed != 1022 {
				t.Fatalf("expected pass 1 to shed exactly 1022 duplicates (<= 1024), got removed=%d", s1.Removed)
			}
			if len(s1.Manifest.Retired) != 3 {
				t.Fatalf("expected 1 complete 3-leg trio preserved after shedding, got %d refs", len(s1.Manifest.Retired))
			}
			triosLeft, err := retiredHistoryStagingConcreteTrios(s1.Manifest)
			if err != nil || len(triosLeft) != 3 {
				t.Fatalf("expected remaining 3 rows to form a complete atomic trio, len=%d err=%v", len(triosLeft), err)
			}

			// Pass 2: removes the complete 3-row trio atomically!
			s2, err := prepareRetiredMetadataSweepWithFS(ctx, dir, s1.Manifest, s1.Next, 1024, retiredMetadataOS)
			if err != nil {
				t.Fatalf("sweep 2: %v", err)
			}
			if s2.Removed != 3 || len(s2.Manifest.Retired) != 0 {
				t.Fatalf("expected pass 2 to remove final 3-row trio atomically, got removed=%d remaining=%d", s2.Removed, len(s2.Manifest.Retired))
			}

			// (b) Limit < 3 (limit=2) on an ordinary 3-row trio MUST NOT exceed limit or bisect trio!
			sSmall, err := prepareRetiredMetadataSweepWithFS(ctx, dir, s1.Manifest, retiredMetadataSweepCursor{}, 2, retiredMetadataOS)
			if err != nil {
				t.Fatalf("sweep limit=2: %v", err)
			}
			if sSmall.Removed != 0 || len(sSmall.Manifest.Retired) != 3 {
				t.Fatalf("expected limit=2 on 3-row trio to defer atomically (removed=0, remaining=3), got removed=%d remaining=%d", sSmall.Removed, len(sSmall.Manifest.Retired))
			}
		})

		// (c) Mixed 683 ordinary + 341 staged trios with limit=1024 respects BOTH removal AND leaf-probe budgets!
		t.Run("mixed_683_ordinary_and_341_staged_probe_bound", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "a-ord"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			bindStaging(t, dir, 0xE6)
			retired := make([]SegmentRef, 0, 683+341*3)
			for i := 0; i < 683; i++ {
				retired = append(retired, SegmentRef{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1),
					Path: fmt.Sprintf("a-ord/ord-%04d.json", i), Size: 8,
					Checksum: checksumBytes([]byte(fmt.Sprintf("m-ord-%d", i))),
				})
			}
			for i := 1; i <= 341; i++ {
				stem := fmt.Sprintf("history/state-domain-change-%04d-%04d", i, i)
				retired = append(retired,
					SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".seg", Size: 8, Checksum: checksumBytes([]byte(stem + ".seg"))},
					SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".idx", Size: 8, Checksum: checksumBytes([]byte(stem + ".idx"))},
					SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".kv", Size: 8, Checksum: checksumBytes([]byte(stem + ".kv"))},
				)
			}
			m := NewManifestForChain(0, 0, nil, ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xE6}).Hex()})
			m.Retired = retired
			sortSegments(m.Retired)

			preSyncProbes := 0
			postSyncProbes := 0
			syncedOnce := false
			fs := retiredMetadataOS
			baseLstat := fs.lstat
			fs.lstat = func(p string) (os.FileInfo, error) {
				ext := filepath.Ext(p)
				if ext == ".json" || ext == ".seg" || ext == ".idx" || ext == ".kv" {
					if filepath.Base(p) != ManifestFile && filepath.Base(p) != SnapshotCatalogFile {
						if !syncedOnce {
							preSyncProbes++
						} else {
							postSyncProbes++
						}
					}
				}
				return baseLstat(p)
			}
			fs.syncDir = func(syncTarget string) error {
				syncedOnce = true
				return syncSnapshotDir(syncTarget)
			}
			res, err := prepareRetiredMetadataSweepWithFS(ctx, dir, m, retiredMetadataSweepCursor{}, 1024, fs)
			if err != nil {
				t.Fatalf("mixed 683/341 sweep: %v", err)
			}
			if res.Removed == 0 || res.Removed > 1024 {
				t.Fatalf("mixed 683/341 sweep expected 0 < removed <= 1024, got removed=%d", res.Removed)
			}
			if preSyncProbes == 0 || preSyncProbes > 1024 {
				t.Fatalf("mixed 683/341 sweep expected 0 < pre-sync probes <= 1024, got preSyncProbes=%d", preSyncProbes)
			}
			if postSyncProbes != res.Removed || postSyncProbes > 1024 {
				t.Fatalf("mixed 683/341 sweep expected post-sync verification probes == removed (%d) <= 1024, got postSyncProbes=%d", res.Removed, postSyncProbes)
			}
		})
	})

	// R13-P2-02: Concrete staging trio construction MUST use exact
	// HistoryStagingColdProver.trio companion predicates (rejecting mismatched
	// dataset, mismatched AggregationSteps, and non-binary history paths!).
	t.Run("r13_p2_02_concrete_staging_trio_rejects_incompatible_companions", func(t *testing.T) {
		hRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 10, AggregationSteps: 1, Path: "history/state-domain-change-1-10.seg", Size: 8, Checksum: checksumBytes([]byte("h"))}
		iRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 10, AggregationSteps: 1, Path: "history/state-domain-change-1-10.idx", Size: 8, Checksum: checksumBytes([]byte("i"))}
		// (a) Wrong dataset on accessor (AccountLatest instead of StateDomainChange)!
		wrongDatasetAcc := SegmentRef{Dataset: SegmentDatasetAccountLatest, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 10, AggregationSteps: 1, Path: "history/state-domain-change-1-10.kv", Size: 8, Checksum: checksumBytes([]byte("a"))}
		if trios, err := historyStagingConcreteTriosFromSlice([]SegmentRef{hRef, iRef, wrongDatasetAcc}); err != nil || len(trios) != 0 {
			t.Fatalf("expected incompatible AccountLatest .kv companion to be rejected, got len=%d err=%v", len(trios), err)
		}
		// (b) Mismatched AggregationSteps!
		wrongStepsAcc := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 10, AggregationSteps: 2, Path: "history/state-domain-change-1-10.kv", Size: 8, Checksum: checksumBytes([]byte("a"))}
		if trios, err := historyStagingConcreteTriosFromSlice([]SegmentRef{hRef, iRef, wrongStepsAcc}); err != nil || len(trios) != 0 {
			t.Fatalf("expected mismatched AggregationSteps companion to be rejected, got len=%d err=%v", len(trios), err)
		}
		// (c) Non-binary legacy history path!
		legacyH := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 10, AggregationSteps: 1, Path: "history/state-domain-change-1-10.json", Size: 8, Checksum: checksumBytes([]byte("h"))}
		goodAcc := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 10, AggregationSteps: 1, Path: "history/state-domain-change-1-10.kv", Size: 8, Checksum: checksumBytes([]byte("a"))}
		if trios, err := historyStagingConcreteTriosFromSlice([]SegmentRef{legacyH, iRef, goodAcc}); err != nil || len(trios) != 0 {
			t.Fatalf("expected non-binary .json history to be rejected, got len=%d err=%v", len(trios), err)
		}
		// (d) Positive control: matching binary trio IS accepted!
		if trios, err := historyStagingConcreteTriosFromSlice([]SegmentRef{hRef, iRef, goodAcc}); err != nil || len(trios) != 3 {
			t.Fatalf("expected matching binary trio to be accepted (len=3), got len=%d err=%v", len(trios), err)
		}
	})

	// R13-P2-03: Nested-directory sync failures MUST persist across retries (even
	// when the unlinked file is already ENOENT), MUST block metadata GC from
	// forgetting the missing ref until sync succeeds, MUST still sync already-unlinked
	// dirs on partial cleanup failure/cancel, and MUST keep abandoned outputs queued!
	t.Run("r13_p2_03_nested_dir_sync_failure_preserved_across_retries_partial_cancel_and_gc", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xE7)
		retRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "latest/sync-fail-old.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r14-p203")}})
		if err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 1, nil)
		m.Retired = []SegmentRef{retRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		latestDirPhys := canonicalSnapshotPath(filepath.Join(dir, "latest"))
		errSyncFail := errors.New("injected nested latest/ dir sync failure")
		failLatestSync := true
		syncFn := func(target string) error {
			if failLatestSync && canonicalSnapshotPath(target) == latestDirPhys {
				return errSyncFail
			}
			return syncSnapshotDir(target)
		}

		// Step 1: Prune unlinks latest/sync-fail-old.json, then latest/ sync fails -> returns error!
		if _, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, syncFn); !errors.Is(err, errSyncFail) {
			t.Fatalf("expected initial prune to return errSyncFail, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, retRef.Path)); !os.IsNotExist(statErr) {
			t.Fatalf("expected file unlinked before dir sync error, statErr=%v", statErr)
		}
		// Step 2: Retry when file is ALREADY ENOENT MUST STILL return errSyncFail (not silent nil!)!
		if _, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, syncFn); !errors.Is(err, errSyncFail) {
			t.Fatalf("expected retry on ENOENT with outstanding dir-sync failure to STILL fail, got: %v", err)
		}
		// Step 3: Metadata GC sweep MUST defer (NOT drop retired ref) while latest/ dir sync fails!
		fsFail := retiredMetadataOS
		fsFail.syncDir = syncFn
		loadedM, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		sweepBlocked, err := prepareRetiredMetadataSweepWithFS(ctx, dir, loadedM, retiredMetadataSweepCursor{}, 64, fsFail)
		if err != nil {
			t.Fatalf("prepareRetiredMetadataSweepWithFS(fail): %v", err)
		}
		if sweepBlocked.Removed != 0 || sweepBlocked.Deferred == "" || len(sweepBlocked.Manifest.Retired) != 1 {
			t.Fatalf("expected metadata GC to defer when containing-dir sync fails, got %+v", sweepBlocked)
		}
		// Step 4: Once latest/ dir sync recovers, BOTH prune retry AND metadata GC succeed cleanly!
		failLatestSync = false
		if _, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(ctx, dir, nil, syncFn); err != nil {
			t.Fatalf("expected retry after dir-sync recovery to succeed, got: %v", err)
		}
		sweepOK, err := prepareRetiredMetadataSweepWithFS(ctx, dir, loadedM, retiredMetadataSweepCursor{}, 64, fsFail)
		if err != nil {
			t.Fatalf("prepareRetiredMetadataSweepWithFS(ok): %v", err)
		}
		if sweepOK.Removed != 1 || len(sweepOK.Manifest.Retired) != 0 {
			t.Fatalf("expected metadata GC to drop ref after dir-sync recovery, got %+v", sweepOK)
		}

		// Step 5: Partial cleanup cancel BEFORE later candidate interrupts cleanly,
		// returns context.Canceled, leaves later file intact, AND STILL flushes already-unlinked dir1!
		dirPart := t.TempDir()
		ref1, err := WriteLatestSegment(dirPart, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "dir1/f1.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("p1")}})
		if err != nil {
			t.Fatal(err)
		}
		ref2, err := WriteLatestSegment(dirPart, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 2, ToTxNum: 2, Path: "dir2/f2.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("p2")}})
		if err != nil {
			t.Fatal(err)
		}
		ref3, err := WriteLatestSegment(dirPart, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 3, ToTxNum: 3, Path: "dir3/f3.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("p3")}})
		if err != nil {
			t.Fatal(err)
		}
		mPart := NewManifest(1, 3, nil)
		mPart.Retired = []SegmentRef{ref1, ref2, ref3}
		if err := PublishManifest(dirPart, mPart); err != nil {
			t.Fatal(err)
		}
		cancelCtx, cancel := context.WithCancel(ctx)
		dir1Phys := canonicalSnapshotPath(filepath.Join(dirPart, "dir1"))
		dir1Synced := false
		prevEvict := testAfterEvictBeforeRemoveHook
		testAfterEvictBeforeRemoveHook = func(_, normRel, _ string) {
			if normRel == "dir1/f1.json" {
				// Cancel during candidate #1 BEFORE candidates #2 and #3!
				cancel()
			}
		}
		defer func() { testAfterEvictBeforeRemoveHook = prevEvict }()
		partRes, partErr := pruneRetiredSegmentFilesContextWithVerifierAndSync(cancelCtx, dirPart, nil, func(target string) error {
			if canonicalSnapshotPath(target) == dir1Phys {
				dir1Synced = true
			}
			return syncSnapshotDir(target)
		})
		if !errors.Is(partErr, context.Canceled) {
			t.Fatalf("expected partial cleanup cancel to return context.Canceled, got res=%+v err=%v", partRes, partErr)
		}
		if !dir1Synced {
			t.Fatal("expected partial cleanup cancel after dir1/f1.json to STILL sync already-unlinked dir1!")
		}
		if _, statErr := os.Stat(filepath.Join(dirPart, "dir2/f2.json")); statErr != nil {
			t.Fatalf("expected later candidate dir2/f2.json to remain untouched after cancel, statErr=%v", statErr)
		}
		if _, statErr := os.Stat(filepath.Join(dirPart, "dir3/f3.json")); statErr != nil {
			t.Fatalf("expected later candidate dir3/f3.json to remain untouched after cancel, statErr=%v", statErr)
		}
	})

	// R13-P2-04: WriteSnapshotInstallProgress and contiguousCoverageBoundForManifest
	// MUST respect contiguous history coverage from tx 1 (never jumping across
	// internal gaps [1..50]+[151..200] OR leading gaps [151..200]!).
	t.Run("r13_p2_04_install_progress_and_leading_gap_consistency", func(t *testing.T) {
		dir := t.TempDir()
		ch1 := binaryStateDomainChange(1, 50, 1, "r14-gap-1")
		h1, i1, a1, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 50,
			Path: "history/state-domain-change-1-50.seg",
		}, []*rawdb.StateDomainChange{ch1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ch2 := binaryStateDomainChange(2, 200, 1, "r14-gap-2")
		h2, i2, a2, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 151, ToTxNum: 200,
			Path: "history/state-domain-change-151-200.seg",
		}, []*rawdb.StateDomainChange{ch2}, nil)
		if err != nil {
			t.Fatal(err)
		}

		// (a) Internal gap [1..50] + [151..200]: WriteSnapshotInstallProgress MUST clamp all 3 stages to 50!
		gappedM := NewManifest(1, 200, []SegmentRef{h1, i1, a1, h2, i2, a2})
		gappedM.Progress = &Progress{HistoryBuildTxNum: 50, AccessorBuildTxNum: 50, HotPruneTxNum: 50}
		installDB := rawdb.NewMemoryDatabase()
		defer installDB.Close()
		if _, err := WriteSnapshotInstallProgress(installDB, gappedM); err != nil {
			t.Fatalf("WriteSnapshotInstallProgress(gapped): %v", err)
		}
		for _, tc := range []struct {
			name  string
			stage rawdb.StageID
		}{
			{"History", rawdb.StageSnapshotHistory},
			{"Accessor", rawdb.StageSnapshotAccessor},
			{"HotPrune", rawdb.StageSnapshotHotPrune},
		} {
			row, ok, err := rawdb.ReadStageProgressRow(installDB, tc.stage)
			if err != nil || !ok || row.BlockNum != 50 {
				t.Fatalf("WriteSnapshotInstallProgress(gapped) %s = %+v ok=%v err=%v, want 50", tc.name, row, ok, err)
			}
		}

		// (b) Leading gap [151..200] inside VisibleTxStart=1: ALL derivation paths MUST yield 0!
		leadingGapNoProg := NewManifest(1, 200, []SegmentRef{h2, i2, a2})
		coldVis, err := coldSnapshotVisibleTxEndFromManifest(leadingGapNoProg, SegmentDatasetStateDomainChange)
		if err != nil || coldVis != 0 {
			t.Fatalf("expected coldSnapshotVisibleTxEndFromManifest(leadingGap VisibleTxStart=1) = 0, got %d err=%v", coldVis, err)
		}
		leadingGapM := NewManifest(1, 200, []SegmentRef{h2, i2, a2})
		leadingGapM.Progress = &Progress{HistoryBuildTxNum: 200, AccessorBuildTxNum: 200, HotPruneTxNum: 200}
		bound := contiguousCoverageBoundForManifest(leadingGapM)
		if bound.HistoryBuildTxNum != 0 || bound.AccessorBuildTxNum != 0 || bound.HotPruneTxNum != 0 {
			t.Fatalf("expected contiguousCoverageBoundForManifest(leadingGap) = 0, got %+v", bound)
		}
		clamped := clampProgressToManifest(leadingGapM.Progress, leadingGapM)
		if clamped.HistoryBuildTxNum != 0 || clamped.AccessorBuildTxNum != 0 || clamped.HotPruneTxNum != 0 {
			t.Fatalf("expected clampProgressToManifest(leadingGap) = 0, got %+v", clamped)
		}
		leadDB := rawdb.NewMemoryDatabase()
		defer leadDB.Close()
		if _, err := WriteSnapshotInstallProgress(leadDB, leadingGapM); err != nil {
			t.Fatalf("WriteSnapshotInstallProgress(leadingGap): %v", err)
		}
		for _, stage := range []rawdb.StageID{rawdb.StageSnapshotHistory, rawdb.StageSnapshotAccessor, rawdb.StageSnapshotHotPrune} {
			if row, ok, err := rawdb.ReadStageProgressRow(leadDB, stage); err != nil || (ok && row.BlockNum != 0) {
				t.Fatalf("WriteSnapshotInstallProgress(leadingGap) %s = %+v ok=%v err=%v, want 0", stage, row, ok, err)
			}
		}

		// (c) Unified origin for windowed [151..200] (VisibleTxStart=151): BOTH
		// coldSnapshotVisibleTxEndFromManifest AND contiguousCoverageBoundForManifest
		// agree on 200, while replacing a genesis-origin [1..200] manifest on disk
		// with [151..200] clamps writeManifestProgressStagesForManifest to 0!
		windowedM := NewManifest(151, 200, []SegmentRef{h2, i2, a2})
		winColdVis, err := coldSnapshotVisibleTxEndFromManifest(windowedM, SegmentDatasetStateDomainChange)
		if err != nil || winColdVis != 200 {
			t.Fatalf("expected coldSnapshotVisibleTxEndFromManifest(windowed 151..200) = 200, got %d err=%v", winColdVis, err)
		}
		winBound := contiguousCoverageBoundForManifest(windowedM)
		if winBound.HistoryBuildTxNum != 200 || winBound.AccessorBuildTxNum != 200 {
			t.Fatalf("expected contiguousCoverageBoundForManifest(windowed 151..200) = 200, got %+v", winBound)
		}
		if err := PublishManifest(dir, windowedM); err != nil {
			t.Fatal(err)
		}
		genesisProposed := NewManifest(1, 200, nil)
		genesisProposed.Progress = &Progress{HistoryBuildTxNum: 200, AccessorBuildTxNum: 200, HotPruneTxNum: 200}
		replDB := rawdb.NewMemoryDatabase()
		defer replDB.Close()
		if err := writeManifestProgressStagesForManifest(replDB, dir, genesisProposed); err != nil {
			t.Fatalf("writeManifestProgressStagesForManifest(prefix-dropped replacement): %v", err)
		}
		for _, stage := range []rawdb.StageID{rawdb.StageSnapshotHistory, rawdb.StageSnapshotAccessor, rawdb.StageSnapshotHotPrune} {
			if row, ok, err := rawdb.ReadStageProgressRow(replDB, stage); err != nil || (ok && row.BlockNum != 0) {
				t.Fatalf("prefix-dropped replacement %s = %+v ok=%v err=%v, want 0", stage, row, ok, err)
			}
		}
	})

	// R13-P2-05: Concurrent pendingOutputScope abandonment under capacity=2 MUST
	// transfer reserved slots atomically to queued capacity and NEVER overflow
	// maxAbandonedOutputsPerDir or maxAbandonedOutputsTotal!
	t.Run("r13_p2_05_concurrent_scope_abandonment_never_exceeds_abandoned_capacity", func(t *testing.T) {
		prevDirCap := maxAbandonedOutputsPerDir
		prevTotalCap := maxAbandonedOutputsTotal
		maxAbandonedOutputsPerDir = 2
		maxAbandonedOutputsTotal = 2
		defer func() {
			maxAbandonedOutputsPerDir = prevDirCap
			maxAbandonedOutputsTotal = prevTotalCap
		}()

		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		historyReadLeaseGate.RLock()
		readerHeld := true
		defer func() {
			if readerHeld {
				historyReadLeaseGate.RUnlock()
			}
		}()

		var overflowDetected atomic.Bool
		stopObserver := make(chan struct{})
		observerDone := make(chan struct{})
		go func() {
			defer close(observerDone)
			for {
				select {
				case <-stopObserver:
					return
				default:
					abandonedBuiltOutputs.mu.Lock()
					tot := abandonedBuiltOutputs.total + abandonedBuiltOutputs.reservedTotal
					if tot > maxAbandonedOutputsTotal {
						overflowDetected.Store(true)
					}
					for d, items := range abandonedBuiltOutputs.byDir {
						if len(items)+abandonedBuiltOutputs.reservedByDir[d] > maxAbandonedOutputsPerDir {
							overflowDetected.Store(true)
						}
					}
					abandonedBuiltOutputs.mu.Unlock()
					runtime.Gosched()
				}
			}
		}()

		var successInstalls atomic.Int64
		var cleanupTransfers atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				scope := newPendingOutputScope(dir)
				for k := 0; k < 2; k++ {
					data := []byte(fmt.Sprintf("r14-p205-g%d-k%d", id, k))
					tmp := filepath.Join(dir, fmt.Sprintf(".p205-g%d-k%d.tmp", id, k))
					if err := os.WriteFile(tmp, data, 0o644); err != nil {
						continue
					}
					out, err := installImmutableSnapshotFile(dir, fmt.Sprintf("history/p205-g%d-k%d.seg", id, k), tmp, uint64(len(data)), checksumBytes(data), scope)
					if err != nil {
						_ = os.Remove(tmp)
					} else if out.Created {
						successInstalls.Add(1)
					}
				}
				cands := scope.ReleaseForCleanup()
				if len(cands) > 0 {
					cleanupTransfers.Add(int64(len(cands)))
				}
				reclaimUnreferencedBuiltOutputs(dir, nil, cands...)
			}(g)
		}
		wg.Wait()
		close(stopObserver)
		<-observerDone

		if overflowDetected.Load() {
			t.Fatal("observed queued + reserved overflowing maxAbandonedOutputsPerDir/Total during concurrent abandonment!")
		}
		if successInstalls.Load() == 0 || cleanupTransfers.Load() == 0 {
			t.Fatalf("expected non-zero installs and transfers under capacity=2, got installs=%d transfers=%d", successInstalls.Load(), cleanupTransfers.Load())
		}
		if got := pendingAbandonedBuiltOutputCount(dir); got == 0 || got > 2 {
			t.Fatalf("expected 0 < queued abandoned count <= 2 while reader lease held, got %d", got)
		}
		historyReadLeaseGate.RUnlock()
		readerHeld = false
		drainAbandonedBuiltOutputs(dir)
		abandonedBuiltOutputs.mu.Lock()
		remTotal, remReserved := abandonedBuiltOutputs.total, abandonedBuiltOutputs.reservedTotal
		abandonedBuiltOutputs.mu.Unlock()
		if remTotal != 0 || remReserved != 0 {
			t.Fatalf("expected clean drain with total=0 reserved=0, got total=%d reserved=%d", remTotal, remReserved)
		}
	})

	// R13-P2-06: unpinOutputOwnership MUST promote already-present entries to MRU
	// front, AND concurrent enqueue/dequeue/scope handoff under -race MUST leave
	// zero leaked pinnedOwnership entries!
	t.Run("r13_p2_06_ownership_unpin_mru_promotion_and_concurrent_enqueue_dequeue_no_pin_leak", func(t *testing.T) {
		prevOwnCap := maxOutputOwnershipPathsPerDir
		maxOutputOwnershipPathsPerDir = 4
		defer func() { maxOutputOwnershipPathsPerDir = prevOwnCap }()

		dir := t.TempDir()
		canonRoot, err := resolveSnapshotRootStrict(dir)
		if err != nil {
			t.Fatal(err)
		}
		// (a) Pin p0 (tail), insert p1, p2, p3 (so p0 is at LRU tail!), unpin p0 ->
		// MUST promote p0 to MRU front so inserting p4 evicts p1 (NOT p0)!
		p0 := filepath.Join(canonRoot, "history", "p0.seg")
		p1 := filepath.Join(canonRoot, "history", "p1.seg")
		p2 := filepath.Join(canonRoot, "history", "p2.seg")
		p3 := filepath.Join(canonRoot, "history", "p3.seg")
		p4 := filepath.Join(canonRoot, "history", "p4.seg")
		ep0 := recordCreatedOutputOwnershipAndPin(canonRoot, p0)
		ep1 := recordCreatedOutputOwnership(canonRoot, p1)
		_ = recordCreatedOutputOwnership(canonRoot, p2)
		_ = recordCreatedOutputOwnership(canonRoot, p3)
		unpinOutputOwnership(canonRoot, p0)
		_ = recordCreatedOutputOwnership(canonRoot, p4)
		if !isOutputOwnershipReclaimable(canonRoot, p0, ep0) {
			t.Fatal("expected unpinned p0 to be promoted to MRU front and survive eviction of 1 entry!")
		}
		if isOutputOwnershipReclaimable(canonRoot, p1, ep1) {
			t.Fatal("expected oldest unpinned tail entry p1 to be evicted instead of recently unpinned p0")
		}

		// (b) Concurrent scope handoff + enqueue/dequeue stress leaves ZERO leaked pinnedOwnership entries!
		dir2 := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir2, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		var stressInstalls atomic.Int64
		var stressTransfers atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 12; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for iter := 0; iter < 4; iter++ {
					scope := newPendingOutputScope(dir2)
					data := []byte(fmt.Sprintf("r14-p206-g%d-i%d", id, iter))
					tmp := filepath.Join(dir2, fmt.Sprintf(".p206-g%d-i%d.tmp", id, iter))
					if err := os.WriteFile(tmp, data, 0o644); err != nil {
						continue
					}
					out, err := installImmutableSnapshotFile(dir2, fmt.Sprintf("history/p206-g%d-i%d.seg", id, iter), tmp, uint64(len(data)), checksumBytes(data), scope)
					if err != nil {
						_ = os.Remove(tmp)
					} else if out.Created {
						stressInstalls.Add(1)
					}
					cands := scope.ReleaseForCleanup()
					if len(cands) > 0 {
						stressTransfers.Add(int64(len(cands)))
					}
					reclaimUnreferencedBuiltOutputs(dir2, nil, cands...)
					drainAbandonedBuiltOutputs(dir2)
				}
			}(g)
		}
		wg.Wait()
		drainAbandonedBuiltOutputs(dir2)
		if stressInstalls.Load() == 0 || stressTransfers.Load() == 0 {
			t.Fatalf("expected non-zero installs and transfers in ownership pin stress, got installs=%d transfers=%d", stressInstalls.Load(), stressTransfers.Load())
		}
		norm2 := normalizeImmutableReadCacheDir(dir2)
		pendingSnapshotOutputs.mu.Lock()
		leakedPins := len(pendingSnapshotOutputs.pinnedOwnership[norm2])
		pendingSnapshotOutputs.mu.Unlock()
		if leakedPins != 0 {
			t.Fatalf("expected 0 leaked pinnedOwnership entries after concurrent stress, got %d", leakedPins)
		}

		// (c) Deleted-root handling cleanly drops queued abandoned candidate and unpins ownership (§5.2)!
		dirDel := filepath.Join(t.TempDir(), "removable-root")
		if err := os.MkdirAll(filepath.Join(dirDel, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		normDel := normalizeImmutableReadCacheDir(dirDel)
		historyReadLeaseGate.RLock()
		scopeDel := newPendingOutputScope(dirDel)
		delData := []byte("r15-deleted-root-cand")
		delTmp := filepath.Join(dirDel, ".del-root.tmp")
		if err := os.WriteFile(delTmp, delData, 0o644); err != nil {
			historyReadLeaseGate.RUnlock()
			t.Fatal(err)
		}
		if _, err := installImmutableSnapshotFile(dirDel, "history/del.seg", delTmp, uint64(len(delData)), checksumBytes(delData), scopeDel); err != nil {
			historyReadLeaseGate.RUnlock()
			t.Fatal(err)
		}
		reclaimUnreferencedBuiltOutputs(dirDel, nil, scopeDel.ReleaseForCleanup()...)
		if got := pendingAbandonedBuiltOutputCount(dirDel); got != 1 {
			historyReadLeaseGate.RUnlock()
			t.Fatalf("expected 1 queued candidate before root removal, got %d", got)
		}
		historyReadLeaseGate.RUnlock()
		if err := os.RemoveAll(dirDel); err != nil {
			t.Fatal(err)
		}
		drainAbandonedBuiltOutputs(dirDel)
		if got := pendingAbandonedBuiltOutputCount(dirDel); got != 0 {
			t.Fatalf("expected deleted-root drain to clear queued candidate, remaining=%d", got)
		}
		pendingSnapshotOutputs.mu.Lock()
		delLeaked := len(pendingSnapshotOutputs.pinnedOwnership[normDel])
		pendingSnapshotOutputs.mu.Unlock()
		if delLeaked != 0 {
			t.Fatalf("expected 0 leaked pinnedOwnership entries after deleted-root drain, got %d", delLeaked)
		}
	})

	// R13-P2-07: Healthy large FetchRemoteSnapshot exceeding maxAbandonedOutputsPerDir
	// MUST succeed without hitting errAbandonedOutputQueueFull or consuming abandoned slots!
	t.Run("r13_p2_07_large_fetch_not_capped_by_abandoned_output_limit", func(t *testing.T) {
		prevDirCap := maxAbandonedOutputsPerDir
		prevTotalCap := maxAbandonedOutputsTotal
		maxAbandonedOutputsPerDir = 4
		maxAbandonedOutputsTotal = 4
		defer func() {
			maxAbandonedOutputsPerDir = prevDirCap
			maxAbandonedOutputsTotal = prevTotalCap
		}()

		srcDir := t.TempDir()
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xE8}).Hex()}
		// Build 4 valid registered binary history trios = 12 files (12 > maxAbandonedOutputsPerDir=4)!
		owner := coldBuilderOwner(0xE8)
		var segs []SegmentRef
		for i := 1; i <= 4; i++ {
			refs := writeStorageRoutingTestSegment(t, srcDir, uint64(i), uint64(i), storageRoutingTestChange(uint64(i), owner, storageRoutingTestSlot(uint64(i)), fmt.Sprintf("val-%02d", i)))
			segs = append(segs, refs...)
		}
		mSrc := NewManifestForChain(1, 4, segs, chain)
		if err := PublishManifest(srcDir, mSrc); err != nil {
			t.Fatal(err)
		}
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := PublishSignedSnapshotCatalog(srcDir, priv); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.FileServer(http.Dir(srcDir)))
		defer srv.Close()

		dstDir := t.TempDir()
		res, err := FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
			BaseURL:     srv.URL,
			Dir:         dstDir,
			Expected:    chain,
			TrustedKeys: []ed25519.PublicKey{pub},
			HTTPClient:  srv.Client(),
		})
		if err != nil {
			t.Fatalf("FetchRemoteSnapshot(12 files with abandoned cap=4) failed: %v", err)
		}
		if res.FilesDownloaded != 10 {
			t.Fatalf("expected 10 downloaded files (8 V7+V13 segments + catalog + published manifest), got %d", res.FilesDownloaded)
		}
		abandonedBuiltOutputs.mu.Lock()
		remReserved := abandonedBuiltOutputs.reservedTotal
		abandonedBuiltOutputs.mu.Unlock()
		if remReserved != 0 {
			t.Fatalf("expected 0 abandoned slots reserved by FetchRemoteSnapshot, got %d", remReserved)
		}
	})

	// R13-P2-08: External-tier batched drain MUST be O(D+Q) (not O(Q*D)), batch-wide
	// metadata errors MUST NOT rebuild the index Q times, and drain under a held
	// reader lease MUST exit via fast probe with 0 manifest reads!
	t.Run("r13_p2_08_external_tier_batch_drain_linear_and_shared_error_and_skip_redundant_drain", func(t *testing.T) {
		const numTiers = 20
		dir := t.TempDir()
		owner := coldBuilderOwner(0xE9)
		var activeRefs []SegmentRef
		for i := 0; i < numTiers; i++ {
			ext := t.TempDir()
			tier := fmt.Sprintf("tier-%02d", i)
			if err := os.Symlink(ext, filepath.Join(dir, tier)); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			ref, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1),
				Path: fmt.Sprintf("%s/active-%02d.json", tier, i),
			}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte(fmt.Sprintf("act-%02d", i))}})
			if err != nil {
				t.Fatal(err)
			}
			activeRefs = append(activeRefs, ref)
		}
		if err := PublishManifest(dir, NewManifest(1, numTiers, activeRefs)); err != nil {
			t.Fatal(err)
		}

		// Enqueue Q=20 external-tier abandoned files behind a held reader lease.
		historyReadLeaseGate.RLock()
		beforeBlockedReads := protectedManifestCacheProdReads.Load()
		for i := 0; i < numTiers; i++ {
			rel := fmt.Sprintf("tier-%02d/abandoned-%02d.seg", i, i)
			data := []byte(fmt.Sprintf("r14-p208-ab-%02d", i))
			tmp := filepath.Join(dir, fmt.Sprintf(".p208-%02d.tmp", i))
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				historyReadLeaseGate.RUnlock()
				t.Fatal(err)
			}
			out, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil)
			if err != nil || !out.Created {
				historyReadLeaseGate.RUnlock()
				t.Fatalf("install %s: out=%+v err=%v", rel, out, err)
			}
			reclaimUnreferencedBuiltOutcome(dir, nil, SegmentRef{Path: rel, Size: uint64(len(data)), Checksum: checksumBytes(data)}, out)
		}
		// Calling drainAbandonedBuiltOutputs while reader lease is held MUST fast-exit with 0 manifest reads!
		beforeFastDrainReads := protectedManifestCacheProdReads.Load()
		drainAbandonedBuiltOutputs(dir)
		if delta := protectedManifestCacheProdReads.Load() - beforeFastDrainReads; delta != 0 {
			historyReadLeaseGate.RUnlock()
			t.Fatalf("expected 0 manifest reads during reader-blocked drainAbandonedBuiltOutputs, got %d", delta)
		}
		_ = beforeBlockedReads
		historyReadLeaseGate.RUnlock()

		// (a) Batch-wide error: corrupt manifest.json temporarily and assert Q=20 batch builds index at most ONCE!
		origManifest, err := os.ReadFile(filepath.Join(dir, ManifestFile))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ManifestFile), []byte("{corrupt"), 0o644); err != nil {
			t.Fatal(err)
		}
		beforeErrReads := protectedManifestCacheProdReads.Load()
		drainAbandonedBuiltOutputs(dir)
		if delta := protectedManifestCacheProdReads.Load() - beforeErrReads; delta > 1 {
			t.Fatalf("expected batch-wide error to read corrupt manifest at most once across 20 candidates (not 20!), got %d", delta)
		}
		if got := pendingAbandonedBuiltOutputCount(dir); got != numTiers {
			t.Fatalf("expected all %d candidates deferred on corrupt manifest, got %d", numTiers, got)
		}

		// (b) Restore valid manifest and drain all 20 external candidates -> O(D+Q), NOT O(Q*D)=400!
		if err := os.WriteFile(filepath.Join(dir, ManifestFile), origManifest, 0o644); err != nil {
			t.Fatal(err)
		}
		beforeDirRes := protectedManifestCacheDirResolutions.Load()
		beforeReads := protectedManifestCacheProdReads.Load()
		drainAbandonedBuiltOutputs(dir)
		if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
			t.Fatalf("expected all %d external candidates reclaimed, remaining=%d", numTiers, got)
		}
		if readDelta := protectedManifestCacheProdReads.Load() - beforeReads; readDelta > 1 {
			t.Fatalf("expected <=1 manifest read for 20-candidate external batch drain, got %d", readDelta)
		}
		if dirDelta := protectedManifestCacheDirResolutions.Load() - beforeDirRes; dirDelta > numTiers*3 {
			t.Fatalf("expected O(D+Q) dir resolutions (<=%d, not Q*D=%d), got %d", numTiers*3, numTiers*numTiers, dirDelta)
		}
	})

	// R13-P2-09: pruneRetiredHistoryRoutingContext MUST do 0 dir resolutions and
	// 0 leaf stats when there are 0 routing candidates (with history/ present and
	// Deferred == false!), AND avoid O(R) leaf stats on nonempty batches while
	// preserving routing leaf-symlink protection!
	t.Run("r13_p2_09_routing_retirement_zero_work_when_empty_and_selective_stats_when_nonempty", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
			t.Fatal(err)
		}
		// Create history/ BEFORE the empty-candidate test so pruneRetiredHistoryRoutingContext
		// actually passes the directory preflight and executes the empty-candidate fast path!
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		const numOrdinary = 200
		segs := make([]SegmentRef, 0, numOrdinary+2)
		for i := 0; i < numOrdinary; i++ {
			rel := fmt.Sprintf("latest/ord-%04d.json", i)
			if err := os.WriteFile(filepath.Join(dir, rel), []byte("ord"), 0o644); err != nil {
				t.Fatal(err)
			}
			segs = append(segs, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1),
				Path: rel, Size: 3, Checksum: checksumBytes([]byte("ord")),
			})
		}
		if err := PublishManifest(dir, NewManifest(1, numOrdinary, segs)); err != nil {
			t.Fatal(err)
		}

		// (a) 0 retired routing candidates -> NOT deferred, ZERO dir resolutions and ZERO leaf stats!
		beforeDir := protectedManifestCacheDirResolutions.Load()
		beforeLeaf := protectedManifestCacheLeafStats.Load()
		resEmpty, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{})
		if err != nil {
			t.Fatalf("pruneRetiredHistoryRoutingContext(empty): %v", err)
		}
		if resEmpty.Deferred || resEmpty.FilesDeleted != 0 {
			t.Fatalf("expected non-deferred 0 deletions on empty routing retired list, got %+v", resEmpty)
		}
		if got := protectedManifestCacheDirResolutions.Load() - beforeDir; got != 0 {
			t.Fatalf("expected 0 dir resolutions when 0 routing candidates exist, got %d", got)
		}
		if got := protectedManifestCacheLeafStats.Load() - beforeLeaf; got != 0 {
			t.Fatalf("expected 0 leaf stats when 0 routing candidates exist, got %d", got)
		}

		// (b) Nonempty routing batch with 200 ordinary active segments: leaf stats stay O(routing refs), NOT 200+!
		actRouteBytes := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte("-act-route")...)
		retRouteBytes := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte("-ret-route")...)
		actRouteCS := checksumBytes(actRouteBytes)
		retRouteCS := checksumBytes(retRouteBytes)
		actDigest, _ := snapshotChecksumDigest(actRouteCS)
		retDigest, _ := snapshotChecksumDigest(retRouteCS)
		actRouteRel := fmt.Sprintf("history/storage-routing-1-2-%s.route", actDigest)
		retRouteRel := fmt.Sprintf("history/storage-routing-1-1-%s.route", retDigest)
		if err := os.WriteFile(filepath.Join(dir, actRouteRel), actRouteBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, retRouteRel), retRouteBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		mNonEmpty := NewManifest(1, numOrdinary, append(append([]SegmentRef(nil), segs...), SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
			FromTxNum: 1, ToTxNum: 2, Path: actRouteRel, Size: uint64(len(actRouteBytes)), Checksum: actRouteCS,
			LookupRoot: checksumBytes([]byte("act-route-meta")),
		}))
		mNonEmpty.Generation = 2
		mNonEmpty.Retired = []SegmentRef{{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
			FromTxNum: 1, ToTxNum: 1, Path: retRouteRel, Size: uint64(len(retRouteBytes)), Checksum: retRouteCS,
			LookupRoot: checksumBytes([]byte("ret-route-meta")),
		}}
		if err := PublishManifest(dir, mNonEmpty); err != nil {
			t.Fatal(err)
		}
		beforeLeaf = protectedManifestCacheLeafStats.Load()
		resNonEmpty, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{})
		if err != nil {
			t.Fatalf("pruneRetiredHistoryRoutingContext(nonempty): %v", err)
		}
		if resNonEmpty.FilesDeleted != 1 {
			t.Fatalf("expected 1 retired routing file deleted, got %+v", resNonEmpty)
		}
		if got := protectedManifestCacheLeafStats.Load() - beforeLeaf; got > 16 {
			t.Fatalf("expected selective leaf stats (<=16 across 200 ordinary refs, NOT 200+), got %d", got)
		}
		if _, statErr := os.Stat(filepath.Join(dir, actRouteRel)); statErr != nil {
			t.Fatalf("active routing file unexpectedly deleted: %v", statErr)
		}

		// (c) Active StorageHistoryRouting leaf symlink still rejected (fail-closed across routing families)!
		symRouteRel := fmt.Sprintf("history/storage-routing-2-3-%s.route", actDigest)
		if err := os.Symlink(filepath.Join(dir, actRouteRel), filepath.Join(dir, symRouteRel)); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		mSym := NewManifest(1, numOrdinary, append(append([]SegmentRef(nil), segs...), SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
			FromTxNum: 2, ToTxNum: 3, Path: symRouteRel, Size: uint64(len(actRouteBytes)), Checksum: actRouteCS,
			LookupRoot: checksumBytes([]byte("act-route-meta")),
		}))
		mSym.Generation = 3
		mSym.Retired = []SegmentRef{{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
			FromTxNum: 1, ToTxNum: 2, Path: actRouteRel, Size: uint64(len(actRouteBytes)), Checksum: actRouteCS,
			LookupRoot: checksumBytes([]byte("act-route-meta")),
		}}
		if err := PublishManifest(dir, mSym); err != nil {
			t.Fatal(err)
		}
		if _, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{}); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected pruneRetiredHistoryRoutingContext to reject active StorageHistoryRouting leaf symlink, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, actRouteRel)); statErr != nil {
			t.Fatalf("active storage routing target was unlinked despite leaf symlink error: %v", statErr)
		}
	})

	// R13-P2-10: Deferred event-retirement trim MUST recheck physical absence AND
	// deletion identity, preserving retired metadata whenever the path was
	// recreated on disk OR replaced by a different retired SegmentRef!
	t.Run("r13_p2_10_deferred_event_retirement_trim_preserves_recreated_and_reretired_file", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "log"), 0o755); err != nil {
			t.Fatal(err)
		}
		origBytes := []byte("r14-p210-event-orig")
		rel := "log/event-log-1-2.seg"
		if err := os.WriteFile(filepath.Join(dir, rel), origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		origRef := SegmentRef{
			Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
			FromTxNum: 1, ToTxNum: 2, Path: rel,
			Size: uint64(len(origBytes)), Checksum: checksumBytes(origBytes),
		}
		m := NewManifest(1, 2, nil)
		m.Retired = []SegmentRef{origRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		unlinkedRefs, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{origRef}, nil, nil, syncSnapshotDir)
		if err != nil || len(unlinkedRefs) != 1 {
			t.Fatalf("deleteObsoleteEventLogCompactionFilesWithSync: refs=%v err=%v", unlinkedRefs, err)
		}
		unlinkedPaths := map[string]struct{}{rel: {}}

		// (a) File recreated on disk before deferred trim runs -> MUST preserve retired metadata!
		if err := os.WriteFile(filepath.Join(dir, rel), origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := trimUnlinkedEventLogRetiredManifestWithRefs(dir, unlinkedPaths, unlinkedRefs); err != nil {
			t.Fatalf("trimUnlinkedEventLogRetiredManifestWithRefs(recreated): %v", err)
		}
		afterRecreate, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(afterRecreate.Retired) != 1 || afterRecreate.Retired[0].Path != rel {
			t.Fatalf("expected recreated event file to keep its retired metadata, got %+v", afterRecreate.Retired)
		}

		// (b) File is ENOENT on disk, but retired metadata changed identity (different checksum/size) -> MUST preserve!
		if err := os.Remove(filepath.Join(dir, rel)); err != nil {
			t.Fatal(err)
		}
		changedRef := origRef
		changedRef.Checksum = checksumBytes([]byte("r14-p210-DIFFERENT-RETIREMENT"))
		changedRef.Size = 29
		mChanged := NewManifest(1, 2, nil)
		mChanged.Generation = afterRecreate.Generation + 1
		mChanged.Retired = []SegmentRef{changedRef}
		if err := PublishManifest(dir, mChanged); err != nil {
			t.Fatal(err)
		}
		if _, err := trimUnlinkedEventLogRetiredManifestWithRefs(dir, unlinkedPaths, unlinkedRefs); err != nil {
			t.Fatalf("trimUnlinkedEventLogRetiredManifestWithRefs(changedRef): %v", err)
		}
		afterChanged, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(afterChanged.Retired) != 1 || afterChanged.Retired[0].Checksum != changedRef.Checksum {
			t.Fatalf("expected changed retired SegmentRef to be preserved by stale trim, got %+v", afterChanged.Retired)
		}

		// (c) Positive control: matching origRef + verified ENOENT on disk -> cleanly trimmed!
		mMatch := NewManifest(1, 2, nil)
		mMatch.Generation = afterChanged.Generation + 1
		mMatch.Retired = []SegmentRef{origRef}
		if err := PublishManifest(dir, mMatch); err != nil {
			t.Fatal(err)
		}
		if _, err := trimUnlinkedEventLogRetiredManifestWithRefs(dir, unlinkedPaths, unlinkedRefs); err != nil {
			t.Fatalf("trimUnlinkedEventLogRetiredManifestWithRefs(match): %v", err)
		}
		afterTrim, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(afterTrim.Retired) != 0 {
			t.Fatalf("expected matching verified-ENOENT retired ref to be trimmed, got %+v", afterTrim.Retired)
		}
	})
}

func TestStorage11_12_Round15_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// R14-P1-01: Batch reclamation MUST fail closed on unstable manifest refresh,
	// detect external manifest replacement during hashing, AND fall back to
	// content-digest checks when filesystem change-time (ctime) is unavailable!
	t.Run("r14_p1_01_batch_reclamation_unstable_manifest_external_replacement_and_no_ctime", func(t *testing.T) {
		runExternalManifestSwap := func(t *testing.T, forceNoCTime bool, swapInRefresh bool) {
			if forceNoCTime {
				prevNoCTime := testForceNoChangeTime.Swap(true)
				defer testForceNoChangeTime.Store(prevNoCTime)
			}
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			candData := []byte("r15-p101-cand-data")
			candRel := "history/cand.json"
			tmp := filepath.Join(dir, ".cand.tmp")
			if err := os.WriteFile(tmp, candData, 0o644); err != nil {
				t.Fatal(err)
			}
			out, err := installImmutableSnapshotFile(dir, candRel, tmp, uint64(len(candData)), checksumBytes(candData), nil)
			if err != nil || !out.Created {
				t.Fatalf("install cand: out=%+v err=%v", out, err)
			}
			// Initial manifest protects a same-length dummy path so an in-place
			// replacement manifest can have the EXACT same byte length and mtime!
			dummyRel := "history/dumy.json"
			if err := os.WriteFile(filepath.Join(dir, dummyRel), candData, 0o644); err != nil {
				t.Fatal(err)
			}
			mDummy := NewManifest(1, 1, []SegmentRef{{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: dummyRel,
				Size: uint64(len(candData)), Checksum: checksumBytes(candData),
			}})
			mCand := NewManifest(1, 1, []SegmentRef{{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: candRel,
				Size: uint64(len(candData)), Checksum: checksumBytes(candData),
			}})
			if err := PublishManifest(dir, mDummy); err != nil {
				t.Fatal(err)
			}
			manifestPath := filepath.Join(dir, ManifestFile)
			origInfo, err := os.Stat(manifestPath)
			if err != nil {
				t.Fatal(err)
			}
			candManifestBytes, err := json.Marshal(mCand)
			if err != nil {
				t.Fatal(err)
			}
			origBytes, err := os.ReadFile(manifestPath)
			if err != nil {
				t.Fatal(err)
			}
			if len(candManifestBytes) != len(origBytes) {
				// Match PublishManifest's exact formatting (with trailing newline if present).
				if len(origBytes) == len(candManifestBytes)+1 && origBytes[len(origBytes)-1] == '\n' {
					candManifestBytes = append(candManifestBytes, '\n')
				}
			}
			if len(candManifestBytes) != len(origBytes) {
				t.Fatalf("expected equal-length manifests for same-size/same-mtime test: orig=%d cand=%d", len(origBytes), len(candManifestBytes))
			}

			swapped := false
			var swapErr error
			doSwap := func() {
				if swapped {
					return
				}
				swapped = true
				// In-place overwrite preserving inode, size, and mtime!
				if f, oErr := os.OpenFile(manifestPath, os.O_WRONLY|os.O_TRUNC, 0o644); oErr != nil {
					swapErr = oErr
				} else {
					if _, wErr := f.Write(candManifestBytes); wErr != nil {
						swapErr = wErr
					}
					if cErr := f.Close(); cErr != nil && swapErr == nil {
						swapErr = cErr
					}
					if swapErr == nil {
						swapErr = os.Chtimes(manifestPath, origInfo.ModTime(), origInfo.ModTime())
					}
				}
			}
			if swapInRefresh {
				prev := testAfterProdManifestLoadInBatchRefreshHook
				testAfterProdManifestLoadInBatchRefreshHook = func(_ string) { doSwap() }
				defer func() { testAfterProdManifestLoadInBatchRefreshHook = prev }()
			} else {
				prev := testDuringImmutableFileHashHook
				testDuringImmutableFileHashHook = func(phys string) {
					if filepath.Base(phys) == "cand.json" {
						doSwap()
					}
				}
				defer func() { testDuringImmutableFileHashHook = prev }()
			}

			res, _ := attemptRemoveUnreferencedBuiltOutputsBatchWithStatus(dir, nil, []builtOutputCleanupCandidate{
				out.cleanupCandidate(SegmentRef{Path: candRel, Size: uint64(len(candData)), Checksum: checksumBytes(candData)}),
			})
			if !swapped || swapErr != nil {
				t.Fatalf("expected external manifest swap hook to fire cleanly: swapped=%v err=%v", swapped, swapErr)
			}
			if _, statErr := os.Stat(filepath.Join(dir, candRel)); statErr != nil {
				t.Fatalf("newly-protected candidate was UNLINKED despite external manifest swap (forceNoCTime=%v swapInRefresh=%v res=%+v): %v", forceNoCTime, swapInRefresh, res, statErr)
			}
		}

		t.Run("unstable_manifest_during_batch_refresh", func(t *testing.T) {
			runExternalManifestSwap(t, false, true)
		})
		t.Run("external_manifest_swap_during_hash", func(t *testing.T) {
			runExternalManifestSwap(t, false, false)
		})
		t.Run("no_ctime_fallback_catches_same_size_same_mtime_in_place_swap", func(t *testing.T) {
			runExternalManifestSwap(t, true, false)
		})
		t.Run("no_ctime_positive_control_reclaims_unreferenced", func(t *testing.T) {
			prevNoCTime := testForceNoChangeTime.Swap(true)
			defer testForceNoChangeTime.Store(prevNoCTime)
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := PublishManifest(dir, NewManifest(1, 1, nil)); err != nil {
				t.Fatal(err)
			}
			candData := []byte("r15-p101-positive-ctrl")
			tmp := filepath.Join(dir, ".pos.tmp")
			if err := os.WriteFile(tmp, candData, 0o644); err != nil {
				t.Fatal(err)
			}
			out, err := installImmutableSnapshotFile(dir, "history/pos.seg", tmp, uint64(len(candData)), checksumBytes(candData), nil)
			if err != nil || !out.Created {
				t.Fatalf("install pos: out=%+v err=%v", out, err)
			}
			reclaimUnreferencedBuiltOutcome(dir, nil, SegmentRef{Path: "history/pos.seg", Size: uint64(len(candData)), Checksum: checksumBytes(candData)}, out)
			if _, statErr := os.Stat(filepath.Join(dir, "history/pos.seg")); !os.IsNotExist(statErr) {
				t.Fatalf("expected positive control under !hasChangeTime to reclaim unreferenced candidate, statErr=%v", statErr)
			}
		})
	})

	// R14-P1-02: History and event-log compaction delete helpers MUST bind
	// pre-sync root, manifest, physical path, and candidate identity BEFORE
	// syncDir(canonRoot) and reject both same-size in-place replacement AND
	// external tier retargeting occurring during syncDir!
	t.Run("r14_p1_02_compactors_pre_sync_identity_rejects_sync_substitutions", func(t *testing.T) {
		for _, isEventLog := range []bool{false, true} {
			for _, retargetTier := range []bool{false, true} {
				name := fmt.Sprintf("eventLog=%v_retargetTier=%v", isEventLog, retargetTier)
				t.Run(name, func(t *testing.T) {
					dir := t.TempDir()
					extA := t.TempDir()
					extB := t.TempDir()
					if err := os.Symlink(extA, filepath.Join(dir, "tier")); err != nil {
						t.Skipf("symlink unsupported: %v", err)
					}
					origBytes := []byte("r15-p102-ORIGINAL-BYTES")
					swapBytes := []byte("r15-p102-SWAPPED!-BYTES")
					if len(origBytes) != len(swapBytes) {
						t.Fatal("test setup mismatch: lengths must match")
					}
					rel := "tier/obsolete-1-2.seg"
					if err := os.WriteFile(filepath.Join(extA, "obsolete-1-2.seg"), origBytes, 0o644); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(extB, "obsolete-1-2.seg"), swapBytes, 0o644); err != nil {
						t.Fatal(err)
					}
					ref := SegmentRef{
						Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
						FromTxNum: 1, ToTxNum: 2, Path: rel,
						Size: uint64(len(origBytes)), Checksum: checksumBytes(origBytes),
					}
					if isEventLog {
						ref.Dataset = SegmentDatasetEventLog
						ref.Kind = SegmentEventLog
					}
					m := NewManifest(1, 2, nil)
					m.Retired = []SegmentRef{ref}
					if err := PublishManifest(dir, m); err != nil {
						t.Fatal(err)
					}
					canonRoot, err := resolveSnapshotRootStrict(dir)
					if err != nil {
						t.Fatal(err)
					}
					swapped := false
					var swapErr error
					syncHook := func(syncTarget string) error {
						if !swapped && canonicalSnapshotPath(syncTarget) == canonRoot {
							swapped = true
							if retargetTier {
								tmpLink := filepath.Join(dir, ".tier-swap")
								_ = os.Remove(tmpLink)
								if sErr := os.Symlink(extB, tmpLink); sErr != nil {
									swapErr = sErr
								} else if rErr := os.Rename(tmpLink, filepath.Join(dir, "tier")); rErr != nil {
									swapErr = rErr
								}
							} else {
								// Replace in-place with same-size, different-byte file (new inode via rename).
								tmp := filepath.Join(extA, ".swap.tmp")
								if wErr := os.WriteFile(tmp, swapBytes, 0o644); wErr != nil {
									swapErr = wErr
								} else if rErr := os.Rename(tmp, filepath.Join(extA, "obsolete-1-2.seg")); rErr != nil {
									swapErr = rErr
								}
							}
						}
						return syncSnapshotDir(syncTarget)
					}
					if isEventLog {
						unlinked, dErr := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{ref}, nil, nil, syncHook)
						if dErr != nil || len(unlinked) != 0 {
							t.Fatalf("expected event compactor to safely skip during-sync substitution (0 unlinked), unlinked=%v err=%v", unlinked, dErr)
						}
					} else {
						if dErr := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{{history: ref}}, nil, syncHook); dErr != nil {
							t.Fatalf("history compactor unexpected error: %v", dErr)
						}
					}
					if !swapped || swapErr != nil {
						t.Fatalf("swap hook failed: swapped=%v err=%v", swapped, swapErr)
					}
					targetPath := filepath.Join(extA, "obsolete-1-2.seg")
					if retargetTier {
						targetPath = filepath.Join(extB, "obsolete-1-2.seg")
					}
					got, rErr := os.ReadFile(targetPath)
					if rErr != nil || !bytes.Equal(got, swapBytes) {
						t.Fatalf("substituted target was unlinked or corrupted! got=%q err=%v", got, rErr)
					}
				})
			}
		}
	})

	// R14-P1-03: Catalog/published-manifest atomic byte writes, FetchRemoteSnapshot
	// catalog write, updateManifestPruneProgressWithSync, actual CompactEventLogs,
	// and external physical-parent sync in verifyAndSyncPhysicalSegmentRefsWithGuard
	// MUST all validate root/file bindings before rename and sync real external dirs!
	t.Run("r14_p1_03_catalog_immutable_manifest_progress_and_event_compaction_guards", func(t *testing.T) {
		swapRootLink := func(t *testing.T, linkPath, newTarget string) error {
			tmpLink := linkPath + ".swap"
			_ = os.Remove(tmpLink)
			if err := os.Symlink(newTarget, tmpLink); err != nil {
				return err
			}
			return os.Rename(tmpLink, linkPath)
		}

		// (a) PublishSignedSnapshotCatalog: root symlink retarget inside testBeforeAtomicBytesRenameHook
		// for BOTH published manifest AND catalog.json!
		for _, targetFile := range []string{"published", SnapshotCatalogFile} {
			t.Run("catalog_atomic_rename_"+targetFile, func(t *testing.T) {
				base := t.TempDir()
				realA := filepath.Join(base, "realA")
				realB := filepath.Join(base, "realB")
				link := filepath.Join(base, "snaplink")
				if err := os.MkdirAll(realA, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(realB, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(realA, link); err != nil {
					t.Skipf("symlink unsupported: %v", err)
				}
				chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xF3}).Hex()}
				ref, err := WriteLatestSegment(link, SegmentRef{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: 1, ToTxNum: 1, Path: "latest/a.json",
				}, []LatestEntry{{Key: coldBuilderOwner(0xF3).AccountID().Bytes(), Value: []byte("cat")}})
				if err != nil {
					t.Fatal(err)
				}
				if err := PublishManifest(link, NewManifestForChain(1, 1, []SegmentRef{ref}, chain)); err != nil {
					t.Fatal(err)
				}
				_, priv, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				swapped := false
				var swapErr error
				prev := testBeforeAtomicBytesRenameHook
				testBeforeAtomicBytesRenameHook = func(_ string, relPath string) {
					match := (targetFile == SnapshotCatalogFile && relPath == SnapshotCatalogFile) ||
						(targetFile == "published" && strings.HasPrefix(relPath, SnapshotPublishedDir+"/"))
					if !swapped && match {
						swapped = true
						swapErr = swapRootLink(t, link, realB)
					}
				}
				_, err = PublishSignedSnapshotCatalog(link, priv)
				testBeforeAtomicBytesRenameHook = prev
				if !swapped || swapErr != nil {
					t.Fatalf("expected atomic-bytes rename hook to fire: swapped=%v err=%v", swapped, swapErr)
				}
				if err == nil {
					t.Fatalf("expected PublishSignedSnapshotCatalog to reject root retarget before %s rename", targetFile)
				}
				if _, statErr := os.Stat(filepath.Join(realB, SnapshotCatalogFile)); !os.IsNotExist(statErr) {
					t.Fatalf("realB received catalog write after root retarget: %v", statErr)
				}
			})
		}

		// (b) FetchRemoteSnapshot: root symlink retarget before catalog.json rename!
		t.Run("fetch_catalog_before_atomic_rename", func(t *testing.T) {
			srcDir := t.TempDir()
			chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xF4}).Hex()}
			ref, err := WriteLatestSegment(srcDir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "latest/f.json",
			}, []LatestEntry{{Key: coldBuilderOwner(0xF4).AccountID().Bytes(), Value: []byte("fetch")}})
			if err != nil {
				t.Fatal(err)
			}
			if err := PublishManifest(srcDir, NewManifestForChain(1, 1, []SegmentRef{ref}, chain)); err != nil {
				t.Fatal(err)
			}
			pub, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := PublishSignedSnapshotCatalog(srcDir, priv); err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.FileServer(http.Dir(srcDir)))
			defer srv.Close()

			base := t.TempDir()
			realA := filepath.Join(base, "realA")
			realB := filepath.Join(base, "realB")
			link := filepath.Join(base, "dstlink")
			if err := os.MkdirAll(realA, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(realB, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(realA, link); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			swapped := false
			var swapErr error
			prev := testBeforeAtomicBytesRenameHook
			testBeforeAtomicBytesRenameHook = func(_ string, relPath string) {
				if !swapped && relPath == SnapshotCatalogFile {
					swapped = true
					swapErr = swapRootLink(t, link, realB)
				}
			}
			_, err = FetchRemoteSnapshot(ctx, FetchRemoteSnapshotOptions{
				BaseURL: srv.URL, Dir: link, Expected: chain, TrustedKeys: []ed25519.PublicKey{pub}, HTTPClient: srv.Client(),
			})
			testBeforeAtomicBytesRenameHook = prev
			if !swapped || swapErr != nil {
				t.Fatalf("expected fetch catalog rename hook to fire: swapped=%v err=%v", swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected FetchRemoteSnapshot to reject root retarget before catalog rename")
			}
			if _, statErr := os.Stat(filepath.Join(realB, SnapshotCatalogFile)); !os.IsNotExist(statErr) {
				t.Fatalf("realB received catalog.json despite root retarget: %v", statErr)
			}
		})

		// (c) updateManifestPruneProgressWithSync: BOTH root symlink retarget AND
		// external manifest.json swap inside testBeforeManifestRenameHook MUST fail closed!
		for _, externalSwap := range []bool{false, true} {
			t.Run(fmt.Sprintf("prune_progress_externalSwap=%v", externalSwap), func(t *testing.T) {
				base := t.TempDir()
				realA := filepath.Join(base, "realA")
				realB := filepath.Join(base, "realB")
				link := filepath.Join(base, "proglink")
				if err := os.MkdirAll(realA, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(realB, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(realA, link); err != nil {
					t.Skipf("symlink unsupported: %v", err)
				}
				mInit := NewManifest(1, 10, nil)
				if err := PublishManifest(link, mInit); err != nil {
					t.Fatal(err)
				}
				swapped := false
				var swapErr error
				prev := testBeforeManifestRenameHook
				testBeforeManifestRenameHook = func(_, _ string) {
					if swapped {
						return
					}
					swapped = true
					if externalSwap {
						mExt := NewManifest(1, 99, nil)
						mExt.Generation = 77
						raw, mErr := json.MarshalIndent(mExt, "", "  ")
						if mErr != nil {
							swapErr = mErr
							return
						}
						tmp := filepath.Join(realA, ".ext-manifest.tmp")
						if wErr := os.WriteFile(tmp, raw, 0o644); wErr != nil {
							swapErr = wErr
						} else {
							swapErr = os.Rename(tmp, filepath.Join(realA, ManifestFile))
						}
					} else {
						swapErr = swapRootLink(t, link, realB)
					}
				}
				err := updateManifestPruneProgressWithSync(link, 5, 5, 5, syncSnapshotDir)
				testBeforeManifestRenameHook = prev
				if !swapped || swapErr != nil {
					t.Fatalf("prune progress hook failed: swapped=%v err=%v", swapped, swapErr)
				}
				if err == nil {
					t.Fatalf("expected updateManifestPruneProgressWithSync to fail closed (externalSwap=%v)", externalSwap)
				}
				if externalSwap {
					after, lErr := LoadProductionManifest(realA)
					if lErr != nil || after.Generation != 77 {
						t.Fatalf("external manifest.json was clobbered by prune progress write! got=%+v err=%v", after, lErr)
					}
				} else if _, statErr := os.Stat(filepath.Join(realB, ManifestFile)); !os.IsNotExist(statErr) {
					t.Fatalf("realB received manifest write after root retarget: %v", statErr)
				}
			})
		}

		// (d) Actual CompactEventLogs root symlink retarget during testBeforeManifestRenameHook!
		t.Run("actual_compact_event_logs_root_retarget_rejected", func(t *testing.T) {
			base := t.TempDir()
			realA := filepath.Join(base, "realA")
			realB := filepath.Join(base, "realB")
			link := filepath.Join(base, "evlink")
			if err := os.MkdirAll(realA, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(realB, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(realA, link); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			cache := NewChainFreezerVerificationCache(link)
			addr := common.BytesToAddress(eventLogTestAddress(0xF5))
			var refs []SegmentRef
			for seg := uint64(0); seg < 2; seg++ {
				from, to := seg*5+1, seg*5+5
				var rows []EventLog
				for b := from; b <= to; b++ {
					var txH, blkH common.Hash
					binary.BigEndian.PutUint64(txH[24:], b*10)
					binary.BigEndian.PutUint64(blkH[24:], b)
					rows = append(rows, EventLog{
						BlockNum: b, BlockHash: blkH, TxHash: txH, Address: addr,
						Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Data: []byte("c")},
					})
				}
				ev, idx := buildV4TestPairForCompactor(t, link, from, to, common.Hash{byte(0xF5 + seg)}, rows)
				refs = append(refs, ev, idx)
				if err := cache.recordTrustedEventLogs(link, idx, []SegmentRef{ev}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := NewAggregator(link).Integrate(1, 10, refs); err != nil {
				t.Fatal(err)
			}
			swapped := false
			var swapErr error
			prev := testBeforeManifestRenameHook
			testBeforeManifestRenameHook = func(_, _ string) {
				if !swapped {
					swapped = true
					swapErr = swapRootLink(t, link, realB)
				}
			}
			_, err := CompactEventLogs(link, EventLogCompactionConfig{TargetBlocks: 10, MaxSourceSegments: 2, VerificationCache: cache})
			testBeforeManifestRenameHook = prev
			if !swapped || swapErr != nil {
				t.Fatalf("expected CompactEventLogs manifest rename hook: swapped=%v err=%v", swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected CompactEventLogs to reject root retarget before manifest rename")
			}
			if _, statErr := os.Stat(filepath.Join(realB, ManifestFile)); !os.IsNotExist(statErr) {
				t.Fatalf("realB received manifest after CompactEventLogs root retarget: %v", statErr)
			}
		})

		// (e) verifyAndSyncPhysicalSegmentRefsWithGuard MUST sync the REAL external
		// physical parent directory for a segment placed under an external tier symlink (§5.2)!
		t.Run("external_physical_parent_dir_synced", func(t *testing.T) {
			dir := t.TempDir()
			ext := t.TempDir()
			if err := os.Symlink(ext, filepath.Join(dir, "exttier")); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			ref, err := WriteLatestSegment(dir, SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "exttier/s.json",
			}, []LatestEntry{{Key: coldBuilderOwner(0xF6).AccountID().Bytes(), Value: []byte("ext-sync")}})
			if err != nil {
				t.Fatal(err)
			}
			canonExt := canonicalSnapshotPath(ext)
			syncedExt := false
			guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, []SegmentRef{ref}, func(syncTarget string) error {
				if canonicalSnapshotPath(syncTarget) == canonExt {
					syncedExt = true
				}
				return syncSnapshotDir(syncTarget)
			})
			if err != nil || guard == nil {
				t.Fatalf("verifyAndSyncPhysicalSegmentRefsWithGuard: guard=%v err=%v", guard, err)
			}
			if !syncedExt {
				t.Fatalf("expected verifyAndSyncPhysicalSegmentRefsWithGuard to sync real external dir %q", canonExt)
			}
		})
	})

	// R14-P1-04: Verified history restore, public OpenStateDomainChangeSegment,
	// V6 accessor companion verification, and split-root multi-file verification
	// MUST all read from the exact authenticated descriptor(s) under ONE
	// operation-wide root binding with ZERO reopen and ZERO tampered rows!
	t.Run("r14_p1_04_verified_history_restore_public_read_v6_accessor_and_split_root", func(t *testing.T) {
		owner := coldBuilderOwner(0xF7)
		slot := storageRoutingTestSlot(1)
		chGood := storageRoutingTestChange(1, owner, slot, "GOOD-VALUE-12345")
		chBad := storageRoutingTestChange(1, owner, slot, "EVIL-VALUE-12345")
		goodDir := t.TempDir()
		badDir := t.TempDir()
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xF7}).Hex()}
		goodSeg, goodIdx, goodAcc, err := writeStateDomainChangeBinaryFilesWithAccessor(goodDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.seg",
		}, []*rawdb.StateDomainChange{chGood})
		if err != nil {
			t.Fatal(err)
		}
		badSeg, _, _, err := writeStateDomainChangeBinaryFilesWithAccessor(badDir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.seg",
		}, []*rawdb.StateDomainChange{chBad})
		if err != nil {
			t.Fatal(err)
		}
		goodSegBytes, err := os.ReadFile(filepath.Join(goodDir, goodSeg.Path))
		if err != nil {
			t.Fatal(err)
		}
		badSegBytes, err := os.ReadFile(filepath.Join(badDir, badSeg.Path))
		if err != nil {
			t.Fatal(err)
		}
		if len(goodSegBytes) != len(badSegBytes) {
			t.Fatalf("expected equal-size good/bad segments: %d vs %d", len(goodSegBytes), len(badSegBytes))
		}
		mGood := NewManifestForChain(1, 1, []SegmentRef{goodSeg, goodIdx, goodAcc}, chain)
		if err := PublishManifest(goodDir, mGood); err != nil {
			t.Fatal(err)
		}

		// (a) verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext post-auth .seg swap!
		t.Run("companion_verify_post_auth_swap", func(t *testing.T) {
			swapped := false
			var swapErr error
			prev := testAfterBinaryAuthBeforeReadHook
			testAfterBinaryAuthBeforeReadHook = func(phys string) {
				if !swapped && strings.HasSuffix(phys, ".seg") {
					swapped = true
					tmp := filepath.Join(filepath.Dir(phys), ".swap-seg.tmp")
					if wErr := os.WriteFile(tmp, badSegBytes, 0o644); wErr != nil {
						swapErr = wErr
					} else {
						swapErr = os.Rename(tmp, phys)
					}
				}
			}
			err := verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx, goodDir, goodSeg, goodIdx, goodAcc)
			testAfterBinaryAuthBeforeReadHook = prev
			// Restore good bytes for subsequent subtests.
			_ = os.WriteFile(filepath.Join(goodDir, goodSeg.Path), goodSegBytes, 0o644)
			if !swapped || swapErr != nil {
				t.Fatalf("swap hook failed: swapped=%v err=%v", swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext to fail closed on post-auth swap")
			}
		})

		// (b) V6 trio post-auth .kv swap: attaches authenticated accessorFile directly (zero .kv reopen) and fails closed!
		t.Run("v6_accessor_post_auth_kv_swap", func(t *testing.T) {
			t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
			v6Dir := t.TempDir()
			r1 := writeCompactionStateDomainChangeSegment(t, v6Dir, 1, 1, binaryStateDomainChange(1, 1, 1, "slot/a"))
			r2 := writeCompactionStateDomainChangeSegment(t, v6Dir, 2, 2, binaryStateDomainChange(2, 2, 1, "slot/b"))
			if err := PublishManifest(v6Dir, NewManifest(1, 2, append(r1, r2...))); err != nil {
				t.Fatal(err)
			}
			compRes, err := CompactHistoryDomain(v6Dir, SegmentDatasetStateDomainChange, CompactionConfig{})
			if err != nil {
				t.Fatalf("CompactHistoryDomain(V6): %v", err)
			}
			v6Seg := compactionRefByKind(t, compRes, SegmentHistory)
			v6Idx := compactionRefByKind(t, compRes, SegmentInverted)
			v6Acc := compactionRefByKind(t, compRes, SegmentAccessor)
			swapped := false
			var swapErr error
			prev := testAfterBinaryAuthBeforeReadHook
			testAfterBinaryAuthBeforeReadHook = func(phys string) {
				if !swapped && strings.HasSuffix(phys, ".kv") {
					swapped = true
					// Replace .kv on disk with garbage of different bytes: if V6
					// reopened .kv by path it would fail with corrupt magic instead of
					// reading the authenticated descriptor cleanly and rejecting on binding!
					tmp := filepath.Join(filepath.Dir(phys), ".corrupt-kv.tmp")
					if wErr := os.WriteFile(tmp, []byte("CORRUPT-KV-DATA"), 0o644); wErr != nil {
						swapErr = wErr
					} else {
						swapErr = os.Rename(tmp, phys)
					}
				}
			}
			err = verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx, v6Dir, v6Seg, v6Idx, v6Acc)
			testAfterBinaryAuthBeforeReadHook = prev
			if !swapped || swapErr != nil {
				t.Fatalf("v6 .kv swap hook failed: swapped=%v err=%v", swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected V6 companion verification to fail closed on post-auth .kv swap")
			}
			if strings.Contains(err.Error(), "magic") {
				t.Fatalf("V6 companion verification REOPENED .kv from path instead of using authenticated descriptor! err=%v", err)
			}
		})

		// (c) OpenStateDomainChangeSegment single-descriptor auth rejects post-auth swap!
		t.Run("public_open_single_fd_post_auth_swap", func(t *testing.T) {
			swapped := false
			var swapErr error
			prev := testAfterBinaryAuthBeforeReadHook
			testAfterBinaryAuthBeforeReadHook = func(phys string) {
				if !swapped && strings.HasSuffix(phys, ".seg") {
					swapped = true
					tmp := filepath.Join(filepath.Dir(phys), ".open-swap.tmp")
					if wErr := os.WriteFile(tmp, badSegBytes, 0o644); wErr != nil {
						swapErr = wErr
					} else {
						swapErr = os.Rename(tmp, phys)
					}
				}
			}
			_, err := OpenStateDomainChangeSegment(goodDir, goodSeg)
			testAfterBinaryAuthBeforeReadHook = prev
			_ = os.WriteFile(filepath.Join(goodDir, goodSeg.Path), goodSegBytes, 0o644)
			if !swapped || swapErr != nil {
				t.Fatalf("open swap hook failed: swapped=%v err=%v", swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected OpenStateDomainChangeSegment to reject post-auth swap")
			}
		})

		// (d) RestoreHistoryFromVerifiedManifestWithOptions post-auth .seg swap:
		// Let manifest verification succeed (1st auth), then swap .seg right after
		// restore's own single-fd auth (2nd auth) -> MUST fail closed AND commit ZERO rows!
		t.Run("restore_history_post_auth_swap_zero_tampered_rows", func(t *testing.T) {
			authCalls := 0
			swapped := false
			var swapErr error
			prev := testAfterBinaryAuthBeforeReadHook
			testAfterBinaryAuthBeforeReadHook = func(phys string) {
				if strings.HasSuffix(phys, ".seg") {
					authCalls++
					if authCalls == 2 && !swapped {
						swapped = true
						tmp := filepath.Join(filepath.Dir(phys), ".restore-swap.tmp")
						if wErr := os.WriteFile(tmp, badSegBytes, 0o644); wErr != nil {
							swapErr = wErr
						} else {
							swapErr = os.Rename(tmp, phys)
						}
					}
				}
			}
			restoreDB := rawdb.NewMemoryDatabase()
			defer restoreDB.Close()
			_, err := RestoreHistoryFromVerifiedManifestWithOptions(restoreDB, goodDir, chain, RestoreVerifiedSnapshotOptions{})
			testAfterBinaryAuthBeforeReadHook = prev
			_ = os.WriteFile(filepath.Join(goodDir, goodSeg.Path), goodSegBytes, 0o644)
			if !swapped || swapErr != nil {
				t.Fatalf("restore swap hook failed: authCalls=%d swapped=%v err=%v", authCalls, swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected RestoreHistoryFromVerifiedManifestWithOptions to reject post-auth .seg swap")
			}
			if gotCh, exists, rErr := rawdb.ReadStateDomainChange(restoreDB, chGood.BlockNum, chGood.Seq); rErr != nil || exists {
				t.Fatalf("expected 0 committed changes after failed verified restore, got exists=%v ch=%+v err=%v", exists, gotCh, rErr)
			}
		})

		// (e) Split-root symlink retarget during multi-file VerifyLoadedManifestFiles!
		t.Run("split_root_retarget_during_verify_loaded_manifest", func(t *testing.T) {
			base := t.TempDir()
			realA := filepath.Join(base, "realA")
			realB := filepath.Join(base, "realB")
			link := filepath.Join(base, "verlink")
			if err := os.MkdirAll(filepath.Join(realA, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(realB, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(realA, link); err != nil {
				t.Skipf("symlink unsupported: %v", err)
			}
			// Mirror identical binary history trio into realA and realB so a split-root
			// check that doesn't pin the operation-wide root inode would falsely succeed!
			for _, ref := range []SegmentRef{goodSeg, goodIdx, goodAcc} {
				raw, rErr := os.ReadFile(filepath.Join(goodDir, ref.Path))
				if rErr != nil {
					t.Fatal(rErr)
				}
				for _, dstRoot := range []string{realA, realB} {
					if wErr := os.WriteFile(filepath.Join(dstRoot, ref.Path), raw, 0o644); wErr != nil {
						t.Fatal(wErr)
					}
				}
			}
			mSplit := NewManifestForChain(1, 1, []SegmentRef{goodSeg, goodIdx, goodAcc}, chain)
			swapped := false
			var swapErr error
			prev := testAfterBinaryAuthBeforeReadHook
			testAfterBinaryAuthBeforeReadHook = func(_ string) {
				if !swapped {
					swapped = true
					tmpLink := link + ".swap"
					_ = os.Remove(tmpLink)
					if sErr := os.Symlink(realB, tmpLink); sErr != nil {
						swapErr = sErr
					} else {
						swapErr = os.Rename(tmpLink, link)
					}
				}
			}
			_, err = VerifyLoadedManifestFiles(link, mSplit, VerifyManifestOptions{Context: ctx})
			testAfterBinaryAuthBeforeReadHook = prev
			if !swapped || swapErr != nil {
				t.Fatalf("split-root swap hook failed: swapped=%v err=%v", swapped, swapErr)
			}
			if err == nil {
				t.Fatal("expected VerifyLoadedManifestFiles to reject split-root symlink retarget across files")
			}
		})
	})

	// R14-P1-05 & R14-P2-02:
	// (a) Clipped [1,20] payload + [1,5] index with identical caller & live manifest
	//     MUST advance StageSnapshotEventLogBuild to 5 (not stay stuck at 0!).
	// (b) State-coupled stage write MUST authenticate replacement [1,5] bad prefix +
	//     valid [6,10] AND NOT poison verifiedEventLogPrefixRefs.
	// (c) Revoking legacy StageSnapshotBuild authority after caching [1,5] unanchored
	//     prefix MUST block [6,10] advancement.
	// (d) Actual Runner.OnePass same-generation root-sync failure MUST return error
	//     and NOT persist StageSnapshotEventLogBuild (§5.2).
	t.Run("r14_p1_05_and_p2_02_event_stage_auth_clipped_frontier_and_revocable_legacy", func(t *testing.T) {
		// (a) R14-P2-02: Identical clipped caller & live manifest [1,20] payload + [1,5] index!
		t.Run("clipped_frontier_identical_caller_live_advances_to_5", func(t *testing.T) {
			dir := t.TempDir()
			db := rawdb.NewMemoryChainDB()
			defer db.Close()
			hashes := make(map[uint64]common.Hash, 20)
			for b := uint64(1); b <= 20; b++ {
				hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
			}
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
			mClipped := NewManifest(0, 0, []SegmentRef{
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 20, Path: "log/ev-1-20.seg", SourceBlockHash: hashes[20].Hex()},
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.idx"},
			})
			if err := PublishManifest(dir, mClipped); err != nil {
				t.Fatal(err)
			}
			chain := &coldBuilderChain{db: db, solidified: 20, canonicalHashes: hashes}
			policy := eventCanonicalScopePolicy{
				verify:              canonicalEventLogTerminalVerifier(chain, 20),
				legacyStateBoundary: newLazyLegacyEventStateBoundary(chain, 20),
			}
			validateFn := func(live *Manifest, targetBlock uint64) (bool, error) {
				return verifyManifestEventSourceRefsWithPolicy(live, 1, targetBlock, policy)
			}
			if err := writeEventLogBuildStageUpToMonotonicForDirValidated(db, dir, mClipped, 20, validateFn); err != nil {
				t.Fatalf("writeEventLogBuildStageUpToMonotonicForDirValidated(clipped identical): %v", err)
			}
			if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 5 {
				t.Fatalf("expected clipped [1,20]+[1,5] identical caller/live to advance stage to 5, got row=%+v exists=%v err=%v", row, exists, err)
			}
		})

		// (b) R14-P1-05: State-coupled writer with caller==live containing bad [1,5] + valid [6,10]
		// MUST authenticate supporting refs (never bypass via callerAuthenticated==false!)
		t.Run("state_coupled_bad_prefix_rejected_without_poisoning_cache", func(t *testing.T) {
			dir := t.TempDir()
			db := rawdb.NewMemoryChainDB()
			defer db.Close()
			hashes := make(map[uint64]common.Hash, 10)
			for b := uint64(1); b <= 10; b++ {
				hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
			}
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 10, hashes[10]); err != nil {
				t.Fatal(err)
			}
			mBadPrefix := NewManifest(0, 0, []SegmentRef{
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-bad.seg", SourceBlockHash: (common.Hash{0xBA, 0xD5}).Hex()},
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-bad.idx"},
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.seg", SourceBlockHash: hashes[10].Hex()},
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.idx"},
			})
			if err := PublishManifest(dir, mBadPrefix); err != nil {
				t.Fatal(err)
			}
			chain := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: hashes}
			policy := eventCanonicalScopePolicy{
				verify:              canonicalEventLogTerminalVerifier(chain, 10),
				legacyStateBoundary: newLazyLegacyEventStateBoundary(chain, 10),
			}
			validateFn := func(live *Manifest, targetBlock uint64) (bool, error) {
				return verifyManifestEventSourceRefsWithPolicy(live, 1, targetBlock, policy)
			}
			// Even when callerManifest == liveManifest (sameEventLogRefsUpTo == true),
			// callerAuthenticated == false MUST invoke validateFn and reject bad [1,5]!
			_, _, err := writeEventLogBuildStageUpToMonotonicForDirValidatedObservedMode(db, dir, mBadPrefix, 10, false, validateFn)
			if err == nil {
				t.Fatal("expected unauthenticated caller==live with bad [1,5] prefix to be rejected")
			}
			if row, exists, rErr := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); rErr != nil || exists {
				t.Fatalf("expected bad prefix NOT to persist stage, got row=%+v exists=%v err=%v", row, exists, rErr)
			}
		})

		// (c) R14-P1-05: Revocable legacy StageSnapshotBuild authority invalidated after caching [1,5]!
		t.Run("revoked_legacy_authority_invalidates_cached_unanchored_prefix", func(t *testing.T) {
			dir := t.TempDir()
			db := rawdb.NewMemoryChainDB()
			defer db.Close()
			hashes := make(map[uint64]common.Hash, 10)
			for b := uint64(1); b <= 10; b++ {
				hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
			}
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 10, hashes[10]); err != nil {
				t.Fatal(err)
			}
			// Grant legacy StageSnapshotBuild authority up to block 5 so unanchored [1,5] is initially valid!
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 5, hashes[5]); err != nil {
				t.Fatal(err)
			}
			legacyPrefix := []SegmentRef{
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-legacy.seg"},
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-legacy.idx"},
			}
			tail := []SegmentRef{
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.seg", SourceBlockHash: hashes[10].Hex()},
				{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.idx"},
			}
			chain := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: hashes}
			runner := NewRunner(chain, Config{
				Dir: dir, Enabled: true, BuildEventLogs: true, EventLogIndependentFrontier: true,
			})
			m1 := NewManifest(0, 0, legacyPrefix)
			if err := PublishManifest(dir, m1); err != nil {
				t.Fatal(err)
			}
			if err := runner.reconcileEventLogBuildStageWithHint(m1, false, 0); err != nil {
				t.Fatalf("initial legacy reconcile [1,5]: %v", err)
			}
			if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 5 {
				t.Fatalf("expected stage 5 under valid legacy authority, got row=%+v exists=%v err=%v", row, exists, err)
			}
			// Now revoke legacy StageSnapshotBuild authority (mismatched hash)!
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 5, common.Hash{0xDE, 0xAD}); err != nil {
				t.Fatal(err)
			}
			m2 := NewManifest(0, 0, append(append([]SegmentRef(nil), legacyPrefix...), tail...))
			m2.Generation = 2
			if err := PublishManifest(dir, m2); err != nil {
				t.Fatal(err)
			}
			if err := runner.reconcileEventLogBuildStageWithHint(m2, false, 5); err == nil {
				t.Fatal("expected revoked legacy StageSnapshotBuild authority to block [6,10] despite cached unanchored [1,5] prefix!")
			}
			if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 5 {
				t.Fatalf("expected stage to remain at 5 after revoked legacy authority, got row=%+v exists=%v err=%v", row, exists, err)
			}
		})

		// (d) §5.2: Actual Runner.OnePass same-generation manifest replacement
		// MUST sync root dir before persisting StageSnapshotEventLogBuild, and a
		// root-sync failure MUST return error without writing the event stage!
		t.Run("onepass_same_gen_root_sync_failure_blocks_event_stage_write", func(t *testing.T) {
			dir := t.TempDir()
			db := rawdb.NewMemoryChainDB()
			defer db.Close()
			owner := coldBuilderOwner(0xF5)
			hashes := make(map[uint64]common.Hash, 10)
			for b := uint64(1); b <= 10; b++ {
				writeColdBuilderChange(t, db, owner, b, b, fmt.Sprintf("v-%d", b))
				hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
			}
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 10, hashes[10]); err != nil {
				t.Fatal(err)
			}
			chain := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: hashes}
			runner := NewRunner(chain, Config{
				Dir: dir, Enabled: true, BuildEventLogs: true,
				HistoryWindow: 5, BatchBlocks: 5,
			})
			errRootSync := errors.New("injected OnePass same-gen root dir sync failure")
			canonDir := canonicalSnapshotPath(dir)
			replacedSameGen := false
			var replaceErr error
			prevPost := testWriteManifestPostRenameSyncHook
			prevSync := syncSnapshotOutputDirHook
			testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
				if !replacedSameGen && canonicalSnapshotPath(syncTarget) == canonDir {
					replacedSameGen = true
					// Replace manifest.json with a SAME-GENERATION manifest carrying an
					// extra valid latest segment so current.Generation == manifest.Generation
					// while !segmentRefSlicesEqual(current.Segments, manifest.Segments)!
					cur, lErr := LoadProductionManifest(dir)
					if lErr != nil {
						replaceErr = lErr
					} else {
						extraData := []byte("same-gen-extra")
						if wErr := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); wErr != nil {
							replaceErr = wErr
						} else if wErr := os.WriteFile(filepath.Join(dir, "latest/extra.json"), extraData, 0o644); wErr != nil {
							replaceErr = wErr
						} else {
							cur.Segments = append(cur.Segments, SegmentRef{
								Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
								FromTxNum: 1, ToTxNum: 1, Path: "latest/extra.json",
								Size: uint64(len(extraData)), Checksum: checksumBytes(extraData),
							})
							sortSegments(cur.Segments)
							raw, mErr := json.Marshal(cur)
							if mErr != nil {
								replaceErr = mErr
							} else {
								replaceErr = os.WriteFile(filepath.Join(dir, ManifestFile), raw, 0o644)
							}
						}
					}
					// Now arm root-sync failure for the upcoming stage-persistence root sync!
					syncSnapshotOutputDirHook = func(tDir string) error {
						if canonicalSnapshotPath(tDir) == canonDir {
							return errRootSync
						}
						return syncSnapshotDir(tDir)
					}
				}
				return syncSnapshotDir(syncTarget)
			}
			_, passErr := runner.OnePass()
			testWriteManifestPostRenameSyncHook = prevPost
			syncSnapshotOutputDirHook = prevSync
			if !replacedSameGen || replaceErr != nil {
				t.Fatalf("same-gen replacement hook failed: replaced=%v err=%v", replacedSameGen, replaceErr)
			}
			if !errors.Is(passErr, errRootSync) {
				t.Fatalf("expected OnePass same-gen replacement root sync failure, got: %v", passErr)
			}
			if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || exists {
				t.Fatalf("expected OnePass same-gen root sync failure NOT to persist StageSnapshotEventLogBuild, got row=%+v exists=%v err=%v", row, exists, err)
			}
		})
	})

	// R14-P1-06: installImmutableSnapshotFileWithAuth MUST revalidate destination
	// absence/identity AND active/published manifest protection immediately before
	// os.Rename in BOTH fast (missing-file) and differing-byte replace branches!
	t.Run("r14_p1_06_immutable_install_pre_rename_destination_protection", func(t *testing.T) {
		// (a) Fast missing-file branch: intervening destination created inside testBeforeImmutableCompanionRenameHook!
		t.Run("fast_branch_intervening_destination_rejected", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := PublishManifest(dir, NewManifest(1, 1, nil)); err != nil {
				t.Fatal(err)
			}
			candData := []byte("r15-p106-fast-cand")
			intervening := []byte("r15-p106-INTERVENING-ACTIVE-BYTES")
			tmp := filepath.Join(dir, ".fast.tmp")
			if err := os.WriteFile(tmp, candData, 0o644); err != nil {
				t.Fatal(err)
			}
			defer os.Remove(tmp)
			hooked := false
			prev := testBeforeImmutableCompanionRenameHook
			testBeforeImmutableCompanionRenameHook = func(d, rel string) {
				if !hooked && rel == "history/target.seg" {
					hooked = true
					_ = os.WriteFile(filepath.Join(d, rel), intervening, 0o644)
				}
			}
			_, err := installImmutableSnapshotFile(dir, "history/target.seg", tmp, uint64(len(candData)), checksumBytes(candData), nil)
			testBeforeImmutableCompanionRenameHook = prev
			if !hooked || err == nil {
				t.Fatalf("expected fast-branch intervening destination to fail closed: hooked=%v err=%v", hooked, err)
			}
			got, rErr := os.ReadFile(filepath.Join(dir, "history/target.seg"))
			if rErr != nil || !bytes.Equal(got, intervening) {
				t.Fatalf("intervening destination was overwritten! got=%q err=%v", got, rErr)
			}
		})

		// (b) Fast missing-file branch AND differing-byte replace branch: active tier
		// symlink retargeted to destination's physical dir inside testBeforeImmutableCompanionRenameHook!
		for _, differingBranch := range []bool{false, true} {
			t.Run(fmt.Sprintf("tier_retarget_differingBranch=%v", differingBranch), func(t *testing.T) {
				dir := t.TempDir()
				extA := t.TempDir()
				extB := t.TempDir()
				if err := os.Symlink(extA, filepath.Join(dir, "tierA")); err != nil {
					t.Skipf("symlink unsupported: %v", err)
				}
				if err := os.Symlink(extB, filepath.Join(dir, "tierB")); err != nil {
					t.Fatal(err)
				}
				activeBytes := []byte("r15-p106-ACTIVE-BYTES")
				if err := os.WriteFile(filepath.Join(extA, "shared.json"), activeBytes, 0o644); err != nil {
					t.Fatal(err)
				}
				if differingBranch {
					if err := os.WriteFile(filepath.Join(extB, "shared.json"), activeBytes, 0o644); err != nil {
						t.Fatal(err)
					}
				}
				m := NewManifest(1, 1, []SegmentRef{{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: 1, ToTxNum: 1, Path: "tierA/shared.json",
					Size: uint64(len(activeBytes)), Checksum: checksumBytes(activeBytes),
				}})
				if err := PublishManifest(dir, m); err != nil {
					t.Fatal(err)
				}
				candData := []byte("r15-p106-DIFFERENT-NEW-BYTES")
				tmp := filepath.Join(dir, ".p106.tmp")
				if err := os.WriteFile(tmp, candData, 0o644); err != nil {
					t.Fatal(err)
				}
				defer os.Remove(tmp)
				hooked := false
				var hookErr error
				prev := testBeforeImmutableCompanionRenameHook
				testBeforeImmutableCompanionRenameHook = func(d, rel string) {
					if !hooked && rel == "tierB/shared.json" {
						hooked = true
						tmpLink := filepath.Join(d, ".tierA-swap")
						_ = os.Remove(tmpLink)
						if sErr := os.Symlink(extB, tmpLink); sErr != nil {
							hookErr = sErr
						} else {
							hookErr = os.Rename(tmpLink, filepath.Join(d, "tierA"))
						}
					}
				}
				_, err := installImmutableSnapshotFile(dir, "tierB/shared.json", tmp, uint64(len(candData)), checksumBytes(candData), nil)
				testBeforeImmutableCompanionRenameHook = prev
				if !hooked || hookErr != nil {
					t.Fatalf("tier retarget hook failed: hooked=%v err=%v", hooked, hookErr)
				}
				if err == nil {
					t.Fatalf("expected installImmutableSnapshotFile (differingBranch=%v) to reject active tier retarget before rename", differingBranch)
				}
				if differingBranch {
					got, rErr := os.ReadFile(filepath.Join(extB, "shared.json"))
					if rErr != nil || !bytes.Equal(got, activeBytes) {
						t.Fatalf("extB/shared.json was overwritten despite active tier retarget! got=%q err=%v", got, rErr)
					}
				} else if _, statErr := os.Stat(filepath.Join(extB, "shared.json")); !os.IsNotExist(statErr) {
					t.Fatalf("extB/shared.json was created despite active tier retarget: %v", statErr)
				}
			})
		}
	})

	// R14-P1-07: Case-insensitive/hardlink OS aliases MUST be protected across
	// retired prune, abandoned reclamation, compaction delete, and immutable install,
	// AND post-eviction active routing leaf substitution MUST be rejected in BOTH
	// pruneRetiredHistoryRoutingContext and CleanupOrphanRoutingFiles!
	t.Run("r14_p1_07_case_insensitive_alias_hardlink_and_post_evict_routing_leaf", func(t *testing.T) {
		// (a) Hardlink alias protection (runs on ALL filesystems, case-sensitive or case-insensitive).
		t.Run("hardlink_alias_protected_across_delete_paths", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "latest1"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(dir, "latest2"), 0o755); err != nil {
				t.Fatal(err)
			}
			data := []byte("r15-p107-hardlink-shared-inode")
			activePath := filepath.Join(dir, "latest1", "active.json")
			sameBaseAlias := filepath.Join(dir, "latest2", "active.json")
			if err := os.WriteFile(activePath, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(activePath, sameBaseAlias); err != nil {
				t.Skipf("hardlink unsupported: %v", err)
			}
			activeRef := SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "latest1/active.json",
				Size: uint64(len(data)), Checksum: checksumBytes(data),
			}
			aliasRef := SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 2, ToTxNum: 2, Path: "latest2/active.json",
				Size: uint64(len(data)), Checksum: checksumBytes(data),
			}
			m := NewManifest(1, 2, []SegmentRef{activeRef})
			m.Retired = []SegmentRef{aliasRef}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			// 1. PruneRetiredSegmentFiles
			pruneRes, err := PruneRetiredSegmentFiles(dir)
			if err != nil {
				t.Fatalf("PruneRetiredSegmentFiles(hardlink): %v", err)
			}
			if pruneRes.FilesDeleted != 0 {
				t.Fatalf("expected PruneRetiredSegmentFiles to protect hardlink alias, deleted=%d", pruneRes.FilesDeleted)
			}
			if _, statErr := os.Stat(sameBaseAlias); statErr != nil {
				t.Fatalf("hardlink alias was unlinked by PruneRetiredSegmentFiles: %v", statErr)
			}
			// 2. Abandoned batch reclamation
			canonRoot, _ := resolveSnapshotRootStrict(dir)
			ep := recordCreatedOutputOwnership(canonRoot, filepath.Join(canonRoot, "latest2", "active.json"))
			_, _ = attemptRemoveUnreferencedBuiltOutputsBatchWithStatus(dir, nil, []builtOutputCleanupCandidate{{ref: aliasRef, ownerEpoch: ep}})
			if _, statErr := os.Stat(sameBaseAlias); statErr != nil {
				t.Fatalf("hardlink alias was unlinked by abandoned reclamation: %v", statErr)
			}
			// 3. Compaction delete
			if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{{history: aliasRef}}, []SegmentRef{activeRef}, syncSnapshotDir); err != nil {
				t.Fatalf("deleteObsoleteHistoryCompactionFilesWithSync(hardlink): %v", err)
			}
			if _, statErr := os.Stat(sameBaseAlias); statErr != nil {
				t.Fatalf("hardlink alias was unlinked by compaction delete: %v", statErr)
			}
		})

		// (b) Case-insensitive filesystem alias protection (e.g. macOS APFS: latest/A.json vs latest/a.json).
		t.Run("case_insensitive_alias_protected_when_fs_is_case_insensitive", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
				t.Fatal(err)
			}
			if !isDirectoryCaseInsensitive(filepath.Join(dir, "latest")) {
				t.Skip("filesystem is case-sensitive")
			}
			data := []byte("r15-p107-case-insensitive-ACTIVE")
			if err := os.WriteFile(filepath.Join(dir, "latest", "A.json"), data, 0o644); err != nil {
				t.Fatal(err)
			}
			activeRef := SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 1, ToTxNum: 1, Path: "latest/A.json",
				Size: uint64(len(data)), Checksum: checksumBytes(data),
			}
			lowerRef := SegmentRef{
				Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
				FromTxNum: 2, ToTxNum: 2, Path: "latest/a.json",
				Size: uint64(len(data)), Checksum: checksumBytes(data),
			}
			m := NewManifest(1, 2, []SegmentRef{activeRef})
			m.Retired = []SegmentRef{lowerRef}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			// 1. PruneRetiredSegmentFiles
			pruneRes, err := PruneRetiredSegmentFiles(dir)
			if err != nil {
				t.Fatalf("PruneRetiredSegmentFiles(case alias): %v", err)
			}
			if pruneRes.FilesDeleted != 0 {
				t.Fatalf("expected case-insensitive alias to be protected in PruneRetiredSegmentFiles, deleted=%d", pruneRes.FilesDeleted)
			}
			// 2. Abandoned batch reclamation
			canonRoot, _ := resolveSnapshotRootStrict(dir)
			ep := recordCreatedOutputOwnership(canonRoot, filepath.Join(canonRoot, "latest", "a.json"))
			_, _ = attemptRemoveUnreferencedBuiltOutputsBatchWithStatus(dir, nil, []builtOutputCleanupCandidate{{ref: lowerRef, ownerEpoch: ep}})
			if _, statErr := os.Stat(filepath.Join(dir, "latest", "A.json")); statErr != nil {
				t.Fatalf("latest/A.json was deleted via latest/a.json case alias: %v", statErr)
			}
			// 3. installImmutableSnapshotFile with differing bytes on latest/a.json MUST fail!
			bad := []byte("r15-p107-OVERWRITE-VIA-LOWERCASE")
			tmp := filepath.Join(dir, ".case.tmp")
			if err := os.WriteFile(tmp, bad, 0o644); err != nil {
				t.Fatal(err)
			}
			defer os.Remove(tmp)
			if _, err := installImmutableSnapshotFile(dir, "latest/a.json", tmp, uint64(len(bad)), checksumBytes(bad), nil); err == nil {
				t.Fatal("expected installImmutableSnapshotFile(latest/a.json) to reject clobbering active latest/A.json on case-insensitive FS")
			}
			got, rErr := os.ReadFile(filepath.Join(dir, "latest", "A.json"))
			if rErr != nil || !bytes.Equal(got, data) {
				t.Fatalf("latest/A.json was corrupted via case alias! got=%q err=%v", got, rErr)
			}
		})

		// (c) Post-eviction active routing leaf replaced with symlink to candidate
		// during testAfterEvictBeforeRemoveHook in BOTH pruneRetiredHistoryRoutingContext
		// AND CleanupOrphanRoutingFiles!
		for _, isOrphan := range []bool{false, true} {
			t.Run(fmt.Sprintf("post_evict_routing_leaf_swap_orphan=%v", isOrphan), func(t *testing.T) {
				dir := t.TempDir()
				if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
					t.Fatal(err)
				}
				actBytes := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte("-r15-act")...)
				candBytes := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte("-r15-cand")...)
				actCS := checksumBytes(actBytes)
				candCS := checksumBytes(candBytes)
				actDig, _ := snapshotChecksumDigest(actCS)
				candDig, _ := snapshotChecksumDigest(candCS)
				actRel := fmt.Sprintf("history/storage-routing-1-2-%s.route", actDig)
				candRel := fmt.Sprintf("history/storage-routing-1-1-%s.route", candDig)
				if err := os.WriteFile(filepath.Join(dir, actRel), actBytes, 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, candRel), candBytes, 0o644); err != nil {
					t.Fatal(err)
				}
				m := NewManifest(1, 2, []SegmentRef{{
					Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
					FromTxNum: 1, ToTxNum: 2, Path: actRel, Size: uint64(len(actBytes)), Checksum: actCS,
					LookupRoot: checksumBytes([]byte("r15-act-meta")),
				}})
				if !isOrphan {
					m.Retired = []SegmentRef{{
						Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
						FromTxNum: 1, ToTxNum: 1, Path: candRel, Size: uint64(len(candBytes)), Checksum: candCS,
						LookupRoot: checksumBytes([]byte("r15-cand-meta")),
					}}
				}
				if err := PublishManifest(dir, m); err != nil {
					t.Fatal(err)
				}
				swapped := false
				var swapErr error
				prev := testAfterEvictBeforeRemoveHook
				testAfterEvictBeforeRemoveHook = func(_, _, phys string) {
					if !swapped {
						swapped = true
						actAbs := filepath.Join(dir, actRel)
						_ = os.Remove(actAbs)
						swapErr = os.Symlink(phys, actAbs)
					}
				}
				var opErr error
				if isOrphan {
					orphanRes, err := CleanupOrphanRoutingFiles(ctx, dir, 0)
					opErr = err
					if opErr == nil && orphanRes.Files != 0 {
						t.Fatalf("expected CleanupOrphanRoutingFiles to delete 0 files on post-evict active leaf swap, got %+v", orphanRes)
					}
				} else {
					pruneRes, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{})
					opErr = err
					if opErr == nil && (!pruneRes.Deferred || pruneRes.FilesDeleted != 0) {
						t.Fatalf("expected pruneRetiredHistoryRoutingContext to defer with 0 deletions on post-evict active leaf swap, got %+v", pruneRes)
					}
				}
				testAfterEvictBeforeRemoveHook = prev
				if !swapped || swapErr != nil {
					t.Fatalf("routing leaf swap hook failed: swapped=%v err=%v", swapped, swapErr)
				}
				if opErr != nil && !strings.Contains(opErr.Error(), "symlink") {
					t.Fatalf("unexpected error from routing cleanup (orphan=%v): %v", isOrphan, opErr)
				}
				if _, statErr := os.Stat(filepath.Join(dir, candRel)); statErr != nil {
					t.Fatalf("candidate routing file was deleted despite post-evict active leaf swap: %v", statErr)
				}
			})
		}
	})

	// R14-P2-01: Bounded GC duplicate-row shedding MUST preserve carried-over
	// Retired multiplicity through actual runner.integrateWithRetiredMetadataSweepValidated!
	t.Run("r14_p2_01_bounded_gc_multiplicity_preserved_through_integration", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xFA}).Hex()}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xFA}, NetworkID: 1,
			SourceID: [32]byte{0xFA, 1}, TargetID: [32]byte{0xFA, 2},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		defer historyStagingRetention.Delete(historyStagingRetentionKey(dir))

		segRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.seg", Size: 8, Checksum: checksumBytes([]byte("p201-seg"))}
		idxRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.idx", Size: 8, Checksum: checksumBytes([]byte("p201-idx"))}
		accRef := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.kv", Size: 8, Checksum: checksumBytes([]byte("p201-kv"))}
		retired := make([]SegmentRef, 0, 2050)
		for i := 0; i < 2048; i++ {
			retired = append(retired, segRef)
		}
		retired = append(retired, idxRef, accRef)
		mInit := NewManifestForChain(0, 0, nil, chain)
		mInit.Retired = retired
		sortSegments(mInit.Retired)
		if err := PublishManifest(dir, mInit); err != nil {
			t.Fatal(err)
		}

		agg := NewAggregator(dir)
		runner := NewRunner(&coldBuilderChain{db: rawdb.NewMemoryChainDB()}, Config{Dir: dir, Enabled: true})

		// Pass 1: sheds 1,024 duplicate .seg copies -> persisted manifest MUST have 1,026 retired rows!
		m1, s1, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 0, nil, mInit, nil)
		if err != nil {
			t.Fatalf("pass 1 integrateWithRetiredMetadataSweepValidated: %v", err)
		}
		if s1.Removed != 1024 || len(m1.Retired) != 1026 {
			t.Fatalf("pass 1 expected Removed=1024 persisted=1026, got Removed=%d len=%d", s1.Removed, len(m1.Retired))
		}
		disk1, err := LoadProductionManifest(dir)
		if err != nil || len(disk1.Retired) != 1026 {
			t.Fatalf("pass 1 persisted manifest.json expected 1026 retired rows (multiplicity preserved!), got %d err=%v", len(disk1.Retired), err)
		}

		// Pass 2: sheds remaining 1,023 duplicate .seg copies -> persisted manifest has complete 3-leg trio!
		m2, s2, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 0, nil, disk1, nil)
		if err != nil {
			t.Fatalf("pass 2 integrateWithRetiredMetadataSweepValidated: %v", err)
		}
		if s2.Removed != 1023 || len(m2.Retired) != 3 {
			t.Fatalf("pass 2 expected Removed=1023 persisted=3, got Removed=%d len=%d", s2.Removed, len(m2.Retired))
		}
		disk2, err := LoadProductionManifest(dir)
		if err != nil || len(disk2.Retired) != 3 {
			t.Fatalf("pass 2 persisted manifest.json expected 3 retired rows, got %d err=%v", len(disk2.Retired), err)
		}

		// Pass 3: drops the final complete 3-leg trio -> persisted manifest has 0 retired rows!
		m3, s3, err := runner.integrateWithRetiredMetadataSweepValidated(ctx, agg, 0, 0, nil, disk2, nil)
		if err != nil {
			t.Fatalf("pass 3 integrateWithRetiredMetadataSweepValidated: %v", err)
		}
		if s3.Removed != 3 || len(m3.Retired) != 0 {
			t.Fatalf("pass 3 expected Removed=3 persisted=0, got Removed=%d len=%d", s3.Removed, len(m3.Retired))
		}
	})

	// R14-P2-03 + Gemini Catch:
	// (a) Renamed deleted-dir sync retry: fails closed when FD unavailable, syncs
	//     retained dir FD + parent dir and clears when FD available.
	// (b) Ordinary retired_metadata_gc: file recreated during syncDir OR between
	//     sweep and manifestPublicationMu commit preserves retired metadata.
	// (c) Gemini catch: mid-hash ENOENT while hasPendingDeletedDirSync is true keeps
	//     ownership & abandoned queue until dir sync succeeds.
	// (d) Event compaction cleanup nested dir-sync failure preserves pending sync (§5.2).
	t.Run("r14_p2_03_renamed_dir_sync_retry_post_sync_gc_recreation_and_mid_hash_enoent", func(t *testing.T) {
		// (a) Renamed deleted-dir retry with and without retained dir FD.
		for _, disableFD := range []bool{true, false} {
			t.Run(fmt.Sprintf("renamed_dir_retry_disableFD=%v", disableFD), func(t *testing.T) {
				prevDisable := testDisablePendingDeletedDirFD.Swap(disableFD)
				defer testDisablePendingDeletedDirFD.Store(prevDisable)
				dir := t.TempDir()
				sub := filepath.Join(dir, "sub")
				if err := os.MkdirAll(sub, 0o755); err != nil {
					t.Fatal(err)
				}
				canonRoot, err := resolveSnapshotRootStrict(dir)
				if err != nil {
					t.Fatal(err)
				}
				canonSub := filepath.Join(canonRoot, "sub")
				subInfo, err := os.Lstat(canonSub)
				if err != nil {
					t.Fatal(err)
				}
				recordPendingDeletedDirSyncWithInfo(canonRoot, map[string]os.FileInfo{canonSub: subInfo}, canonSub)
				if !hasPendingDeletedDirSync(canonRoot, canonSub) {
					t.Fatal("expected pending deleted dir sync recorded")
				}
				// Rename sub -> sub-moved while dir-sync is pending!
				if err := os.Rename(canonSub, filepath.Join(canonRoot, "sub-moved")); err != nil {
					t.Fatal(err)
				}
				fdSynced := false
				parentSynced := false
				prevFDHook := syncPendingDeletedDirFDHook
				syncPendingDeletedDirFDHook = func(f *os.File) error {
					fdSynced = true
					return f.Sync()
				}
				defer func() { syncPendingDeletedDirFDHook = prevFDHook }()
				_, retryErr := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, func(syncTarget string) error {
					if canonicalSnapshotPath(syncTarget) == canonRoot {
						parentSynced = true
					}
					return syncSnapshotDir(syncTarget)
				})
				if disableFD {
					if retryErr == nil {
						t.Fatal("expected retryPendingDeletedDirSyncs without retained FD to fail closed on renamed dir (NOT silently clear!)")
					}
					if !hasPendingDeletedDirSync(canonRoot, canonSub) {
						t.Fatal("pending deleted-dir sync was silently cleared despite missing/renamed dir without retained FD!")
					}
					clearPendingDeletedDirSync(canonRoot, canonSub)
				} else {
					if retryErr != nil {
						t.Fatalf("expected retryPendingDeletedDirSyncs with retained FD to succeed: %v", retryErr)
					}
					if !fdSynced || !parentSynced {
						t.Fatalf("expected BOTH retained dir FD sync (%v) and parent dir sync (%v)", fdSynced, parentSynced)
					}
					if hasPendingDeletedDirSync(canonRoot, canonSub) {
						t.Fatal("expected pending deleted-dir sync to clear after retained FD + parent sync")
					}
				}
			})
		}

		// (b) Ordinary retired_metadata_gc: file recreated during syncDir AND before
		// manifestPublicationMu commit MUST preserve retired metadata!
		for _, recreateDuringSync := range []bool{true, false} {
			t.Run(fmt.Sprintf("retired_gc_recreate_duringSync=%v", recreateDuringSync), func(t *testing.T) {
				dir := t.TempDir()
				if err := os.MkdirAll(filepath.Join(dir, "latest"), 0o755); err != nil {
					t.Fatal(err)
				}
				rel := "latest/recreated.json"
				candAbs := filepath.Join(dir, rel)
				m := NewManifest(1, 1, nil)
				m.Retired = []SegmentRef{{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: 1, ToTxNum: 1, Path: rel, Size: 8, Checksum: checksumBytes([]byte("rec-file")),
				}}
				if err := PublishManifest(dir, m); err != nil {
					t.Fatal(err)
				}
				fs := retiredMetadataOS
				baseLstat := fs.lstat
				lstatCalls := 0
				if recreateDuringSync {
					fs.syncDir = func(syncTarget string) error {
						_ = os.WriteFile(candAbs, []byte("recreated-in-sync"), 0o644)
						return syncSnapshotDir(syncTarget)
					}
				} else {
					// Simulate recreation right AFTER prepareRetiredMetadataSweepWithFS's
					// post-sync check returns and BEFORE adjustBaseLocked under manifestPublicationMu!
					fs.lstat = func(p string) (os.FileInfo, error) {
						if p == candAbs {
							lstatCalls++
							if lstatCalls == 2 {
								// Return ENOENT for post-sync check, then write file immediately so
								// call #3 inside adjustBaseLocked under manifestPublicationMu sees it!
								info, err := baseLstat(p)
								_ = os.WriteFile(candAbs, []byte("recreated-pre-lock"), 0o644)
								return info, err
							}
						}
						return baseLstat(p)
					}
				}
				runner := NewRunner(&coldBuilderChain{db: rawdb.NewMemoryChainDB()}, Config{Dir: dir, Enabled: true})
				updated, sweep, err := runner.integrateWithRetiredMetadataSweepFS(ctx, NewAggregator(dir), 1, 1, nil, m, fs)
				if err != nil {
					t.Fatalf("integrateWithRetiredMetadataSweepFS: %v", err)
				}
				if sweep.Removed != 0 || len(updated.Retired) != 1 {
					t.Fatalf("expected recreated retired file to preserve metadata (duringSync=%v), got sweep=%+v retired=%d", recreateDuringSync, sweep, len(updated.Retired))
				}
			})
		}

		// (c) Gemini catch: mid-hash ENOENT while hasPendingDeletedDirSync is true MUST
		// keep the abandoned candidate & ownership pinned until dir sync recovers!
		t.Run("mid_hash_enoent_preserves_pending_dir_sync_obligation", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := PublishManifest(dir, NewManifest(1, 1, nil)); err != nil {
				t.Fatal(err)
			}
			data := []byte("r15-gemini-mid-hash")
			tmp := filepath.Join(dir, ".gem.tmp")
			if err := os.WriteFile(tmp, data, 0o644); err != nil {
				t.Fatal(err)
			}
			out, err := installImmutableSnapshotFile(dir, "history/gem.seg", tmp, uint64(len(data)), checksumBytes(data), nil)
			if err != nil || !out.Created {
				t.Fatalf("install gem: out=%+v err=%v", out, err)
			}
			canonRoot, _ := resolveSnapshotRootStrict(dir)
			canonHist := filepath.Join(canonRoot, "history")
			// Inject a pending deleted-dir sync obligation on history/ AND remove the file mid-hash!
			recordPendingDeletedDirSync(canonRoot, canonHist)
			errSync := errors.New("injected history dir sync failure")
			prevSync := syncSnapshotOutputDirHook
			syncSnapshotOutputDirHook = func(syncTarget string) error {
				if canonicalSnapshotPath(syncTarget) == canonHist {
					return errSync
				}
				return syncSnapshotDir(syncTarget)
			}
			prevHash := testDuringImmutableFileHashHook
			removedInHash := false
			testDuringImmutableFileHashHook = func(phys string) {
				if !removedInHash && filepath.Base(phys) == "gem.seg" {
					removedInHash = true
					_ = os.Remove(phys)
				}
			}
			reclaimUnreferencedBuiltOutcome(dir, nil, SegmentRef{Path: "history/gem.seg", Size: uint64(len(data)), Checksum: checksumBytes(data)}, out)
			testDuringImmutableFileHashHook = prevHash
			syncSnapshotOutputDirHook = prevSync
			if !removedInHash {
				t.Fatal("expected mid-hash hook to remove gem.seg")
			}
			if got := pendingAbandonedBuiltOutputCount(dir); got != 1 {
				t.Fatalf("expected mid-hash ENOENT with failed dir sync to keep candidate queued, got %d", got)
			}
			// Now dir sync succeeds -> drain clears both pending dir sync and queued candidate!
			drainAbandonedBuiltOutputs(dir)
			if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
				t.Fatalf("expected drain after sync recovery to clear candidate, got %d", got)
			}
			if hasPendingDeletedDirSync(canonRoot, canonHist) {
				t.Fatal("expected pending deleted-dir sync on history/ to clear after recovery")
			}
		})

		// (d) §5.2: Event compaction cleanup nested dir-sync failure preserves pending sync!
		t.Run("event_compaction_nested_dir_sync_failure_preserved", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "log"), 0o755); err != nil {
				t.Fatal(err)
			}
			evBytes := []byte("r15-ev-nested-sync")
			rel := "log/ev-1-2.seg"
			if err := os.WriteFile(filepath.Join(dir, rel), evBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			ref := SegmentRef{
				Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
				FromTxNum: 1, ToTxNum: 2, Path: rel,
				Size: uint64(len(evBytes)), Checksum: checksumBytes(evBytes),
			}
			m := NewManifest(1, 2, nil)
			m.Retired = []SegmentRef{ref}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			canonRoot, _ := resolveSnapshotRootStrict(dir)
			canonLog := filepath.Join(canonRoot, "log")
			errLogSync := errors.New("injected log dir sync failure")
			_, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{ref}, nil, nil, func(syncTarget string) error {
				if canonicalSnapshotPath(syncTarget) == canonLog {
					return errLogSync
				}
				return syncSnapshotDir(syncTarget)
			})
			if !errors.Is(err, errLogSync) {
				t.Fatalf("expected injected log dir sync error, got: %v", err)
			}
			if !hasPendingDeletedDirSync(canonRoot, canonLog) {
				t.Fatal("expected failed event compaction nested dir sync to record pending deleted-dir sync")
			}
			if _, err := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, syncSnapshotDir); err != nil {
				t.Fatalf("flushDeletedDirsWithSyncTracking: %v", err)
			}
			if hasPendingDeletedDirSync(canonRoot, canonLog) {
				t.Fatal("expected pending deleted-dir sync on log/ to clear on retry")
			}
		})
	})

	// R14-P2-04: Actual Runner.OnePass AND actual prepared-latest retry MUST use
	// clampProgressToManifestFrom(..., manifestHistoryCoverageOrigin(manifest)) so
	// a prefix-dropped replacement manifest [151,200] (replacing a VisibleTxStart=1
	// manifest) NEVER advances StageSnapshotHistory or StageSnapshotAccessor to 200!
	t.Run("r14_p2_04_runner_onepass_and_prepared_latest_retry_prefix_drop", func(t *testing.T) {
		buildRangeTrio := func(t *testing.T, dir string, from, to uint64, tag byte) []SegmentRef {
			t.Helper()
			owner := coldBuilderOwner(tag)
			ranges := make([]*rawdb.StateTxRange, 0, to-from+1)
			for b := from; b <= to; b++ {
				ranges = append(ranges, &rawdb.StateTxRange{BlockNum: b, BlockHash: common.Hash{byte(b), tag}, BeginTxNum: b, EndTxNum: b})
			}
			ch := storageRoutingTestChange(from, owner, storageRoutingTestSlot(from), fmt.Sprintf("trio-%d-%d", from, to))
			ch.BlockHash = ranges[0].BlockHash
			h, idx, acc, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
				FromTxNum: from, ToTxNum: to, Path: fmt.Sprintf("history/state-domain-change-%d-%d.seg", from, to),
			}, []*rawdb.StateDomainChange{ch}, ranges)
			if err != nil {
				t.Fatal(err)
			}
			return []SegmentRef{h, idx, acc}
		}

		// (a) Actual Runner.OnePass builds [1..20] (VisibleTxStart=1); right after
		// publication and before stage persistence, manifest.json is replaced by a
		// prefix-dropped [11..20] manifest (VisibleTxStart=11) -> StageSnapshotHistory
		// and StageSnapshotAccessor MUST remain 0 (NOT 20)!
		t.Run("runner_onepass_prefix_drop", func(t *testing.T) {
			dir := t.TempDir()
			db := rawdb.NewMemoryChainDB()
			defer db.Close()
			owner := coldBuilderOwner(0xFB)
			hashes := make(map[uint64]common.Hash, 25)
			for b := uint64(1); b <= 25; b++ {
				writeColdBuilderChange(t, db, owner, b, b, fmt.Sprintf("p204-%d", b))
				hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
			}
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 25, hashes[25]); err != nil {
				t.Fatal(err)
			}
			// Pre-build a valid [11..20] prefix-dropped trio to swap into manifest.json!
			trioDrop := buildRangeTrio(t, dir, 11, 20, 0xFB)
			canonDir := canonicalSnapshotPath(dir)
			swapped := false
			var swapErr error
			prevPost := testWriteManifestPostRenameSyncHook
			testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
				if !swapped && canonicalSnapshotPath(syncTarget) == canonDir {
					swapped = true
					cur, lErr := LoadProductionManifest(dir)
					if lErr != nil {
						swapErr = lErr
					} else {
						// Leave mDrop.Progress nil so coldSnapshotVisibleTxEndFromManifestFrom
						// succeeds with liveVisibleEnd=0 and execution reaches line 2140's
						// clampProgressToManifestFrom(manifest.Progress, current, origin) directly!
						mDrop := NewManifest(11, 20, trioDrop)
						mDrop.Generation = cur.Generation + 1
						raw, mErr := json.Marshal(mDrop)
						if mErr != nil {
							swapErr = mErr
						} else {
							swapErr = os.WriteFile(filepath.Join(dir, ManifestFile), raw, 0o644)
						}
					}
				}
				return syncSnapshotDir(syncTarget)
			}
			chain := &coldBuilderChain{db: db, solidified: 25, canonicalHashes: hashes}
			runner := NewRunner(chain, Config{Dir: dir, Enabled: true, HistoryWindow: 5, BatchBlocks: 20})
			_, err := runner.OnePass()
			testWriteManifestPostRenameSyncHook = prevPost
			if err != nil {
				t.Fatalf("OnePass(prefix-drop): %v", err)
			}
			if !swapped || swapErr != nil {
				t.Fatalf("OnePass prefix-drop swap hook failed: swapped=%v err=%v", swapped, swapErr)
			}
			if got, _, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotHistory); err != nil || got != 0 {
				t.Fatalf("expected OnePass to clamp StageSnapshotHistory to 0 on prefix-dropped [11,20] replacement, got %d err=%v", got, err)
			}
			if got, _, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotAccessor); err != nil || got != 0 {
				t.Fatalf("expected OnePass to clamp StageSnapshotAccessor to 0 on prefix-dropped [11,20] replacement, got %d err=%v", got, err)
			}
		})

		// (b) Actual prepared-latest publish merges with [1..200] (VisibleTxStart=1);
		// right after publication and before stage persistence, manifest.json is
		// replaced by a prefix-dropped [151..200] + latest manifest (VisibleTxStart=151)
		// -> StageSnapshotHistory MUST remain 0 (NOT 200)!
		t.Run("prepared_latest_retry_prefix_drop", func(t *testing.T) {
			dir := t.TempDir()
			db := rawdb.NewMemoryDatabase()
			defer db.Close()
			if err := rawdb.WriteStateAccountLatest(db, coldBuilderOwner(0xFC), []byte("p204-latest")); err != nil {
				t.Fatal(err)
			}
			h10 := writeColdBuilderCanonicalBlock(t, db, 10)
			head := seedTestMuHashHead(t, db, 10, 100, h10)
			// Publish initial full [1..200] manifest (VisibleTxStart=1) before prepared latest cut commits!
			trio1 := buildRangeTrio(t, dir, 1, 150, 0xFC)
			trio2 := buildRangeTrio(t, dir, 151, 200, 0xFD)
			mFull := NewManifest(1, 200, append(append([]SegmentRef(nil), trio1...), trio2...))
			mFull.Progress = &Progress{HistoryBuildTxNum: 200, AccessorBuildTxNum: 200}
			if err := PublishManifest(dir, mFull); err != nil {
				t.Fatal(err)
			}

			ch := &coldBuilderChain{db: db, solidified: 5, canonicalHashes: map[uint64]common.Hash{10: head.BlockHash}}
			runner := NewRunner(ch, Config{Dir: dir, Enabled: true, LatestBuildBlocks: 1, HistoryWindow: 1000, BatchBlocks: 1})
			built, deferred, err := runner.latestPassWithStatusContext(ctx)
			if err != nil || built || !deferred {
				t.Fatalf("prepare deferred latest cut: built=%v deferred=%v err=%v", built, deferred, err)
			}
			canonDir := canonicalSnapshotPath(dir)
			swapped := false
			var swapErr error
			prevPost := testWriteManifestPostRenameSyncHook
			testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
				if !swapped && canonicalSnapshotPath(syncTarget) == canonDir {
					swapped = true
					cur, lErr := LoadProductionManifest(dir)
					if lErr != nil {
						swapErr = lErr
					} else {
						// Keep latest segments + trio2 [151..200], drop prefix trio1 [1..150],
						// and advance VisibleTxStart=151!
						var kept []SegmentRef
						for _, seg := range cur.Segments {
							if seg.Dataset == SegmentDatasetStateDomainChange && seg.ToTxNum <= 150 {
								continue
							}
							kept = append(kept, seg)
						}
						mDrop := NewManifest(151, 200, kept)
						mDrop.Generation = cur.Generation + 1
						mDrop.Progress = &Progress{
							LatestBuildTxNum:   cur.Progress.LatestBuildTxNum,
							HistoryBuildTxNum:  200,
							AccessorBuildTxNum: 200,
						}
						raw, mErr := json.Marshal(mDrop)
						if mErr != nil {
							swapErr = mErr
						} else {
							swapErr = os.WriteFile(filepath.Join(dir, ManifestFile), raw, 0o644)
						}
					}
				}
				return syncSnapshotDir(syncTarget)
			}
			ch.solidified = 10
			built, deferred, err = runner.latestPassWithStatusContext(ctx)
			testWriteManifestPostRenameSyncHook = prevPost
			if err != nil || !built || deferred {
				t.Fatalf("prepared-latest retry publish: built=%v deferred=%v err=%v", built, deferred, err)
			}
			if !swapped || swapErr != nil {
				t.Fatalf("prepared-latest prefix-drop swap hook failed: swapped=%v err=%v", swapped, swapErr)
			}
			if got, _, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotHistory); err != nil || got != 0 {
				t.Fatalf("expected prepared-latest retry to clamp StageSnapshotHistory to 0 on prefix-dropped [151,200] replacement, got %d err=%v", got, err)
			}
		})
	})

	// R14-P2-05: Standalone event-log builders (BuildEventLogV5SegmentFromReader)
	// MUST retain abandoned-queue capacity slot AND ownership pin through
	// CheckEventLogSegment failure so concurrent builders cannot overflow capacity
	// and LRU churn cannot break deferred reclamation!
	t.Run("r14_p2_05_standalone_event_validation_failure_preserves_slot_and_ownership_pin", func(t *testing.T) {
		prevDirCap := maxAbandonedOutputsPerDir
		prevTotalCap := maxAbandonedOutputsTotal
		prevOwnCap := maxOutputOwnershipPathsPerDir
		maxAbandonedOutputsPerDir = 1
		maxAbandonedOutputsTotal = 1
		maxOutputOwnershipPathsPerDir = 2
		defer func() {
			maxAbandonedOutputsPerDir = prevDirCap
			maxAbandonedOutputsTotal = prevTotalCap
			maxOutputOwnershipPathsPerDir = prevOwnCap
		}()

		dir := t.TempDir()
		if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		addr := common.BytesToAddress(eventLogTestAddress(0xFD))
		var txH, blkH common.Hash
		binary.BigEndian.PutUint64(txH[24:], 10)
		binary.BigEndian.PutUint64(blkH[24:], 1)
		rows := []EventLog{{
			BlockNum: 1, BlockHash: blkH, TxHash: txH, Address: addr,
			Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Data: []byte("standalone")},
		}}

		historyReadLeaseGate.RLock()
		readerHeld := true
		defer func() {
			if readerHeld {
				historyReadLeaseGate.RUnlock()
			}
		}()

		var installedRel string
		errCheckFail := errors.New("injected standalone CheckEventLogSegment failure")
		prevCheckHook := testBeforeStandaloneEventLogCheckHook
		testBeforeStandaloneEventLogCheckHook = func(_ string, rel string) error {
			installedRel = rel
			return errCheckFail
		}
		_, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "", 1, 1)
		testBeforeStandaloneEventLogCheckHook = prevCheckHook
		if !errors.Is(err, errCheckFail) || installedRel == "" {
			t.Fatalf("expected BuildEventLogV5SegmentFromReader to return injected check failure: rel=%q err=%v", installedRel, err)
		}
		if got := pendingAbandonedBuiltOutputCount(dir); got != 1 {
			t.Fatalf("expected failed standalone event build under held reader lease to queue 1 abandoned candidate, got %d", got)
		}
		// Capacity=1 is now FULL -> a 2nd concurrent builder MUST be rejected by abandoned queue cap!
		tmp2 := filepath.Join(dir, ".overflow2.tmp")
		if err := os.WriteFile(tmp2, []byte("overflow"), 0o644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmp2)
		if _, capErr := installImmutableSnapshotFile(dir, "log/overflow2.seg", tmp2, 8, checksumBytes([]byte("overflow")), nil); !errors.Is(capErr, errAbandonedOutputQueueFull) {
			t.Fatalf("expected 2nd concurrent install to hit errAbandonedOutputQueueFull under cap=1, got: %v", capErr)
		}
		// Churn ownership LRU past maxOutputOwnershipPathsPerDir=2: pinned candidate MUST survive!
		canonRoot, _ := resolveSnapshotRootStrict(dir)
		for i := 0; i < 4; i++ {
			_ = recordCreatedOutputOwnership(canonRoot, filepath.Join(canonRoot, "log", fmt.Sprintf("churn-%d.seg", i)))
		}
		historyReadLeaseGate.RUnlock()
		readerHeld = false
		drainAbandonedBuiltOutputs(dir)
		if _, statErr := os.Stat(filepath.Join(dir, installedRel)); !os.IsNotExist(statErr) {
			t.Fatalf("expected standalone corrupted event file to be reclaimed after reader unlock despite LRU churn, statErr=%v", statErr)
		}
		abandonedBuiltOutputs.mu.Lock()
		remTotal, remReserved := abandonedBuiltOutputs.total, abandonedBuiltOutputs.reservedTotal
		abandonedBuiltOutputs.mu.Unlock()
		normDir := normalizeImmutableReadCacheDir(dir)
		pendingSnapshotOutputs.mu.Lock()
		leakedPins := len(pendingSnapshotOutputs.pinnedOwnership[normDir])
		pendingSnapshotOutputs.mu.Unlock()
		if remTotal != 0 || remReserved != 0 || leakedPins != 0 {
			t.Fatalf("expected clean zero state after drain, got total=%d reserved=%d leakedPins=%d", remTotal, remReserved, leakedPins)
		}
	})

	// R14-P2-06: Deferred event-log retired trim MUST strictly require exact
	// expectedRefs (nil/missing path-only rejected!), recheck post-sync absence,
	// AND preserve retryable pending trims in Runner.tryCompactEventLogs without
	// marking eventLogCompactIdleGen!
	t.Run("r14_p2_06_deferred_event_trim_strict_identity_and_budget_retry_preservation", func(t *testing.T) {
		dir := t.TempDir()
		cache := NewChainFreezerVerificationCache(dir)
		addr := common.BytesToAddress(eventLogTestAddress(0xFE))
		topic := common.Hash{0xFE}
		var refs []SegmentRef
		for seg := uint64(0); seg < 4; seg++ {
			from, to := seg*10+1, seg*10+10
			var rows []EventLog
			for b := from; b <= to; b++ {
				var txH, blkH common.Hash
				binary.BigEndian.PutUint64(txH[24:], b*10)
				binary.BigEndian.PutUint64(blkH[24:], b)
				rows = append(rows, EventLog{
					BlockNum: b, BlockHash: blkH, TxHash: txH, Address: addr,
					Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Topics: [][]byte{topic[:]}, Data: []byte("p206")},
				})
			}
			ev, idx := buildV4TestPairForCompactor(t, dir, from, to, common.Hash{byte(0x40 + seg)}, rows)
			refs = append(refs, ev, idx)
			if err := cache.recordTrustedEventLogs(dir, idx, []SegmentRef{ev}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := NewAggregator(dir).Integrate(1, 40, refs); err != nil {
			t.Fatal(err)
		}
		// Pass 1: defer retired trim -> 4 unlinked refs!
		res1, err := CompactEventLogs(dir, EventLogCompactionConfig{
			TargetBlocks: 20, MaxSourceSegments: 2, VerificationCache: cache, DeferRetiredTrim: true,
		})
		if err != nil || !res1.Compacted || len(res1.UnlinkedRefs) != 4 {
			t.Fatalf("pass 1: res=%+v err=%v", res1, err)
		}
		// (a) nil expectedRefs MUST refuse to trim!
		pathSet := make(map[string]struct{}, len(res1.UnlinkedPaths))
		for _, p := range res1.UnlinkedPaths {
			pathSet[p] = struct{}{}
		}
		trimmedNil, err := trimUnlinkedEventLogRetiredManifestWithRefs(dir, pathSet, nil)
		if err != nil {
			t.Fatalf("trimUnlinkedEventLogRetiredManifestWithRefs(nil): %v", err)
		}
		if trimmedNil != 0 {
			t.Fatalf("expected nil expectedRefs to trim 0 retired rows, got %d", trimmedNil)
		}
		// (b) Exported CompactEventLogs with PendingRetiredTrim ONLY (missing PendingRetiredTrimRefs) refuses to trim!
		resNoRefs, err := CompactEventLogs(dir, EventLogCompactionConfig{
			TargetBlocks: 20, MaxSourceSegments: 2, VerificationCache: cache, DeferRetiredTrim: true,
			PendingRetiredTrim: res1.UnlinkedPaths,
		})
		if err != nil || !resNoRefs.Compacted {
			t.Fatalf("pass 2 (path-only): res=%+v err=%v", resNoRefs, err)
		}
		if resNoRefs.RetiredTrimmed != 0 {
			t.Fatalf("expected path-only PendingRetiredTrim without PendingRetiredTrimRefs to trim 0, got %d", resNoRefs.RetiredTrimmed)
		}
		// (c) Post-sync recreation during syncSnapshotOutputDirHook preserves recreated retired ref!
		recreateRel := res1.UnlinkedRefs[0].Path
		prevSync := syncSnapshotOutputDirHook
		recreated := false
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if !recreated {
				recreated = true
				_ = os.WriteFile(filepath.Join(dir, recreateRel), []byte("recreated-in-trim-sync"), 0o644)
			}
			return syncSnapshotDir(syncTarget)
		}
		trimmedRec, err := trimUnlinkedEventLogRetiredManifestWithRefs(dir, map[string]struct{}{recreateRel: {}}, map[string]SegmentRef{recreateRel: res1.UnlinkedRefs[0]})
		syncSnapshotOutputDirHook = prevSync
		if err != nil {
			t.Fatalf("trim(recreate during sync): %v", err)
		}
		if !recreated || trimmedRec != 0 {
			t.Fatalf("expected file recreated during trim sync to be preserved: recreated=%v trimmed=%d", recreated, trimmedRec)
		}
		_ = os.Remove(filepath.Join(dir, recreateRel))

		// (d) Runner.tryCompactEventLogs retry preservation: fail dir-sync during idle
		// deferred trim -> pendingEventLogRetiredTrimRefs preserved, eventLogCompactIdleGen == 0,
		// then once sync recovers, next tryCompactEventLogs trims cleanly and sets idleGen!
		runner := NewRunner(&coldBuilderChain{db: rawdb.NewMemoryChainDB()}, Config{
			Dir: dir, Enabled: true, BuildEventLogs: true, CompactEventLogs: true,
			EventLogCompaction: EventLogCompactionConfig{
				TargetBlocks: 20, MaxSourceSegments: 2, VerificationCache: cache,
			},
		})
		allPendingRefs := append(append([]SegmentRef(nil), res1.UnlinkedRefs...), resNoRefs.UnlinkedRefs...)
		runner.compactionBudget.pendingEventLogRetiredTrim = make([]string, 0, len(allPendingRefs))
		runner.compactionBudget.pendingEventLogRetiredTrimRefs = make(map[string]SegmentRef, len(allPendingRefs))
		for _, r := range allPendingRefs {
			runner.compactionBudget.pendingEventLogRetiredTrim = append(runner.compactionBudget.pendingEventLogRetiredTrim, r.Path)
			runner.compactionBudget.pendingEventLogRetiredTrimRefs[r.Path] = r
		}
		errTrimSync := errors.New("injected trim dir sync failure")
		prevSync = syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			return errTrimSync
		}
		_, _, _ = runner.tryCompactEventLogs(ctx, false)
		syncSnapshotOutputDirHook = prevSync
		if len(runner.compactionBudget.pendingEventLogRetiredTrimRefs) != len(allPendingRefs) {
			t.Fatalf("expected retryable dir-sync failure to preserve all %d pendingEventLogRetiredTrimRefs, got %d", len(allPendingRefs), len(runner.compactionBudget.pendingEventLogRetiredTrimRefs))
		}
		if runner.compactionBudget.eventLogCompactIdleGen != 0 {
			t.Fatalf("expected eventLogCompactIdleGen == 0 while retryable pending trims remain, got %d", runner.compactionBudget.eventLogCompactIdleGen)
		}
		// Now sync recovers -> next tryCompactEventLogs trims all pending refs and advances idleGen!
		evRes, _, err := runner.tryCompactEventLogs(ctx, false)
		if err != nil {
			t.Fatalf("tryCompactEventLogs(recovery): %v", err)
		}
		if evRes.RetiredTrimmed != len(allPendingRefs) {
			t.Fatalf("expected recovery tryCompactEventLogs to trim all %d refs, got res=%+v", len(allPendingRefs), evRes)
		}
		if len(runner.compactionBudget.pendingEventLogRetiredTrimRefs) != 0 || runner.compactionBudget.eventLogCompactIdleGen == 0 {
			t.Fatalf("expected clean state after trim recovery: remaining=%d idleGen=%d", len(runner.compactionBudget.pendingEventLogRetiredTrimRefs), runner.compactionBudget.eventLogCompactIdleGen)
		}
	})

	// R14-P2-07 & R14-P2-08:
	// (a) R=20 protected + Q=20 abandoned ALL named shared.seg -> O(R+Q) dir
	//     resolutions (<=90, NOT Q*R=400+) and <=1 manifest read!
	// (b) Persistent beginPendingSnapshotBuild -> 20 reclaim calls do 0 manifest reads!
	// (c) Nonempty routing batch across 20 unrelated external tiers -> honest
	//     dirDelta <= 10 and leafDelta <= 10!
	// (d) checkStagedPublicationRetiredRetention dropping 341 complete trios (1,023
	//     files) from history/ calls syncSnapshotOutputDirHook <= 1 time for history/
	//     (NOT 1,023!) AND rejects if one file is recreated during that coalesced sync!
	t.Run("r14_p2_07_and_p2_08_repeated_basename_active_build_routing_and_staged_retention_perf", func(t *testing.T) {
		// (a) Repeated basename shared.json across R=20 protected + Q=20 abandoned tiers!
		t.Run("repeated_basename_linear_batch_reclamation", func(t *testing.T) {
			const R, Q = 20, 20
			dir := t.TempDir()
			var activeRefs []SegmentRef
			for i := 0; i < R; i++ {
				ext := t.TempDir()
				tier := fmt.Sprintf("prot-%02d", i)
				if err := os.Symlink(ext, filepath.Join(dir, tier)); err != nil {
					t.Skipf("symlink unsupported: %v", err)
				}
				payload := []byte(fmt.Sprintf("prot-%02d", i))
				if err := os.WriteFile(filepath.Join(ext, "shared.json"), payload, 0o644); err != nil {
					t.Fatal(err)
				}
				activeRefs = append(activeRefs, SegmentRef{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1),
					Path: fmt.Sprintf("%s/shared.json", tier), Size: uint64(len(payload)), Checksum: checksumBytes(payload),
				})
			}
			if err := PublishManifest(dir, NewManifest(1, R, activeRefs)); err != nil {
				t.Fatal(err)
			}
			historyReadLeaseGate.RLock()
			for i := 0; i < Q; i++ {
				ext := t.TempDir()
				tier := fmt.Sprintf("cand-%02d", i)
				if err := os.Symlink(ext, filepath.Join(dir, tier)); err != nil {
					historyReadLeaseGate.RUnlock()
					t.Fatal(err)
				}
				rel := fmt.Sprintf("%s/shared.json", tier)
				data := []byte(fmt.Sprintf("cand-%02d", i))
				tmp := filepath.Join(dir, fmt.Sprintf(".rb-%02d.tmp", i))
				if err := os.WriteFile(tmp, data, 0o644); err != nil {
					historyReadLeaseGate.RUnlock()
					t.Fatal(err)
				}
				out, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil)
				if err != nil || !out.Created {
					historyReadLeaseGate.RUnlock()
					t.Fatalf("install %s: out=%+v err=%v", rel, out, err)
				}
				reclaimUnreferencedBuiltOutcome(dir, nil, SegmentRef{Path: rel, Size: uint64(len(data)), Checksum: checksumBytes(data)}, out)
			}
			historyReadLeaseGate.RUnlock()

			beforeDir := protectedManifestCacheDirResolutions.Load()
			beforeReads := protectedManifestCacheProdReads.Load()
			drainAbandonedBuiltOutputs(dir)
			dirDelta := protectedManifestCacheDirResolutions.Load() - beforeDir
			readDelta := protectedManifestCacheProdReads.Load() - beforeReads
			if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
				t.Fatalf("expected all %d repeated-basename candidates reclaimed, remaining=%d", Q, got)
			}
			if readDelta > 1 {
				t.Fatalf("expected <=1 manifest read for repeated-basename batch, got %d", readDelta)
			}
			if dirDelta > (R+Q)*3 {
				t.Fatalf("expected O(R+Q) dir resolutions (<=%d, NOT Q*R=%d), got %d", (R+Q)*3, Q*R, dirDelta)
			}
		})

		// (b) Persistent beginPendingSnapshotBuild: 20 reclaim calls do 0 manifest reads!
		t.Run("active_build_fast_deferral_zero_manifest_reads", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := PublishManifest(dir, NewManifest(1, 1, nil)); err != nil {
				t.Fatal(err)
			}
			endBuild := beginPendingSnapshotBuild(dir)
			type installedItem struct {
				ref SegmentRef
				out immutableInstallOutcome
			}
			items := make([]installedItem, 0, 20)
			for i := 0; i < 20; i++ {
				rel := fmt.Sprintf("history/b-%02d.seg", i)
				data := []byte(fmt.Sprintf("actbuild-%02d", i))
				tmp := filepath.Join(dir, fmt.Sprintf(".ab-%02d.tmp", i))
				if err := os.WriteFile(tmp, data, 0o644); err != nil {
					endBuild()
					t.Fatal(err)
				}
				out, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil)
				if err != nil || !out.Created {
					endBuild()
					t.Fatalf("install %s: out=%+v err=%v", rel, out, err)
				}
				items = append(items, installedItem{
					ref: SegmentRef{Path: rel, Size: uint64(len(data)), Checksum: checksumBytes(data)},
					out: out,
				})
			}
			// Measure strictly the 20 reclaimUnreferencedBuiltOutcome + drainAbandonedBuiltOutputs calls!
			beforeReads := protectedManifestCacheProdReads.Load()
			for _, it := range items {
				reclaimUnreferencedBuiltOutcome(dir, nil, it.ref, it.out)
			}
			for i := 0; i < 5; i++ {
				drainAbandonedBuiltOutputs(dir)
			}
			readDelta := protectedManifestCacheProdReads.Load() - beforeReads
			if readDelta != 0 {
				endBuild()
				t.Fatalf("expected 0 manifest reads while beginPendingSnapshotBuild is active, got %d", readDelta)
			}
			if got := pendingAbandonedBuiltOutputCount(dir); got != 20 {
				endBuild()
				t.Fatalf("expected 20 candidates deferred while build active, got %d", got)
			}
			endBuild()
			drainAbandonedBuiltOutputs(dir)
			if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
				t.Fatalf("expected all 20 candidates reclaimed after build finished, remaining=%d", got)
			}
		})

		// (c) Nonempty routing batch across 20 unrelated external tiers -> O(routing), NOT 20+!
		t.Run("routing_nonempty_skips_unrelated_external_tiers", func(t *testing.T) {
			const unrelatedTiers = 20
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			segs := make([]SegmentRef, 0, unrelatedTiers+1)
			for i := 0; i < unrelatedTiers; i++ {
				ext := t.TempDir()
				tier := fmt.Sprintf("utier-%02d", i)
				if err := os.Symlink(ext, filepath.Join(dir, tier)); err != nil {
					t.Skipf("symlink unsupported: %v", err)
				}
				if err := os.WriteFile(filepath.Join(ext, fmt.Sprintf("ord-%02d.json", i)), []byte("ord"), 0o644); err != nil {
					t.Fatal(err)
				}
				segs = append(segs, SegmentRef{
					Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
					FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1),
					Path: fmt.Sprintf("%s/ord-%02d.json", tier, i), Size: 3, Checksum: checksumBytes([]byte("ord")),
				})
			}
			actBytes := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte("-p208-act")...)
			retBytes := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte("-p208-ret")...)
			actCS := checksumBytes(actBytes)
			retCS := checksumBytes(retBytes)
			actDig, _ := snapshotChecksumDigest(actCS)
			retDig, _ := snapshotChecksumDigest(retCS)
			actRel := fmt.Sprintf("history/storage-routing-1-2-%s.route", actDig)
			retRel := fmt.Sprintf("history/storage-routing-1-1-%s.route", retDig)
			if err := os.WriteFile(filepath.Join(dir, actRel), actBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, retRel), retBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			segs = append(segs, SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
				FromTxNum: 1, ToTxNum: 2, Path: actRel, Size: uint64(len(actBytes)), Checksum: actCS,
				LookupRoot: checksumBytes([]byte("p208-act-meta")),
			})
			m := NewManifest(1, unrelatedTiers, segs)
			m.Retired = []SegmentRef{{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
				FromTxNum: 1, ToTxNum: 1, Path: retRel, Size: uint64(len(retBytes)), Checksum: retCS,
				LookupRoot: checksumBytes([]byte("p208-ret-meta")),
			}}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			beforeDir := protectedManifestCacheDirResolutions.Load()
			beforeLeaf := protectedManifestCacheLeafStats.Load()
			res, err := pruneRetiredHistoryRoutingContext(ctx, dir, retiredMetadataSweepCursor{})
			if err != nil || res.FilesDeleted != 1 {
				t.Fatalf("pruneRetiredHistoryRoutingContext: res=%+v err=%v", res, err)
			}
			if dirDelta := protectedManifestCacheDirResolutions.Load() - beforeDir; dirDelta > 10 {
				t.Fatalf("expected routing cleanup to skip %d unrelated external tiers (dirDelta<=10), got %d", unrelatedTiers, dirDelta)
			}
			if leafDelta := protectedManifestCacheLeafStats.Load() - beforeLeaf; leafDelta > 10 {
				t.Fatalf("expected routing cleanup leaf stats <=10, got %d", leafDelta)
			}
		})

		// (d) checkStagedPublicationRetiredRetention dropping 341 complete trios (1,023 files)
		// from history/ MUST coalesce directory syncs (<=1 sync for history/, NOT 1,023!)
		// AND reject if a dropped file is recreated during that coalesced sync!
		t.Run("staged_publication_retention_coalesces_dir_syncs_and_catches_recreation", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
				t.Fatal(err)
			}
			stageRoot := t.TempDir()
			hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
			if err != nil {
				t.Fatal(err)
			}
			defer hot.Close()
			stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
			if err != nil {
				t.Fatal(err)
			}
			defer stage.Close()
			staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
				Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xAB}, NetworkID: 1,
				SourceID: [32]byte{0xAB, 1}, TargetID: [32]byte{0xAB, 2},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := staging.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			binding := &historyStagingRetentionBinding{manager: staging, ready: true}
			binding.readyAtomic.Store(true)

			const numTrios = 341
			retired := make([]SegmentRef, 0, numTrios*3)
			for i := 1; i <= numTrios; i++ {
				stem := fmt.Sprintf("history/state-domain-change-%04d-%04d", i, i)
				retired = append(retired,
					SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".seg", Size: 8, Checksum: checksumBytes([]byte(stem + ".seg"))},
					SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".idx", Size: 8, Checksum: checksumBytes([]byte(stem + ".idx"))},
					SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: uint64(i), ToTxNum: uint64(i), Path: stem + ".kv", Size: 8, Checksum: checksumBytes([]byte(stem + ".kv"))},
				)
			}
			chain := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xAB}).Hex()}
			prior := NewManifestForChain(0, 0, nil, chain)
			prior.Retired = retired
			next := NewManifestForChain(0, 0, nil, chain)
			next.Generation = 2

			canonHist := canonicalSnapshotPath(filepath.Join(dir, "history"))
			histSyncs := 0
			prevSync := syncSnapshotOutputDirHook
			syncSnapshotOutputDirHook = func(syncTarget string) error {
				if canonicalSnapshotPath(syncTarget) == canonHist {
					histSyncs++
				}
				return syncSnapshotDir(syncTarget)
			}
			err = checkStagedPublicationRetiredRetention(dir, prior, next, binding)
			syncSnapshotOutputDirHook = prevSync
			if err != nil {
				t.Fatalf("checkStagedPublicationRetiredRetention(341 trios): %v", err)
			}
			if histSyncs != 1 {
				t.Fatalf("expected coalesced history/ dir sync == 1 across 1,023 dropped files (NOT 1,023!), got %d", histSyncs)
			}

			// Now recreate one of the 1,023 files DURING the coalesced sync -> MUST reject!
			recreatePath := filepath.Join(dir, retired[0].Path)
			prevSync = syncSnapshotOutputDirHook
			syncSnapshotOutputDirHook = func(syncTarget string) error {
				if canonicalSnapshotPath(syncTarget) == canonHist {
					_ = os.WriteFile(recreatePath, []byte("recreated-in-coalesced-sync"), 0o644)
				}
				return syncSnapshotDir(syncTarget)
			}
			err = checkStagedPublicationRetiredRetention(dir, prior, next, binding)
			syncSnapshotOutputDirHook = prevSync
			if err == nil {
				t.Fatal("expected checkStagedPublicationRetiredRetention to reject file recreated during coalesced sync")
			}
		})
	})
}

type r16CountingKVStore struct {
	ethdb.KeyValueStore
	blockGets atomic.Int64
}

func (c *r16CountingKVStore) Get(key []byte) ([]byte, error) {
	// Count canonical block hash / raw block lookups (prefix 'n' / 'b' / 'h' in rawdb schema).
	if len(key) > 0 && (key[0] == 'n' || key[0] == 'b' || key[0] == 'h') {
		c.blockGets.Add(1)
	}
	return c.KeyValueStore.Get(key)
}

func TestStorage11_12_Round16_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// R15-P1-01: State-coupled production default event-stage writer (nil
	// verifyLive callback) AND state-coupled Runner.reconcileEventLogBuildStage
	// MUST enforce hash-verified StageSnapshotBuild authority for unanchored
	// legacy payloads!
	t.Run("r15_p1_01_state_coupled_default_writer_enforces_legacy_stage_authority", func(t *testing.T) {
		dir := t.TempDir()
		db := rawdb.NewMemoryChainDB()
		defer db.Close()
		hashes := make(map[uint64]common.Hash, 10)
		for b := uint64(1); b <= 10; b++ {
			hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 10, hashes[10]); err != nil {
			t.Fatal(err)
		}
		m := NewManifest(0, 0, []SegmentRef{
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-legacy.seg"},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5-legacy.idx"},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.seg", SourceBlockHash: hashes[10].Hex()},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.idx"},
		})
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		chain := &coldBuilderChain{db: db, solidified: 10, canonicalHashes: hashes}
		runner := NewRunner(chain, Config{Dir: dir, Enabled: true, BuildEventLogs: true})

		// (a) Missing StageSnapshotBuild -> default writer AND state-coupled Runner MUST NOT advance!
		if err := writeEventLogBuildStageMonotonicForDir(db, dir, m); err != nil {
			t.Fatalf("unexpected error on missing legacy authority: %v", err)
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || exists {
			t.Fatalf("default writer accepted unanchored [1,5] without StageSnapshotBuild! row=%+v exists=%v err=%v", row, exists, err)
		}
		if err := runner.reconcileEventLogBuildStage(m); err != nil {
			t.Fatalf("unexpected error from state-coupled reconcile on missing legacy authority: %v", err)
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || exists {
			t.Fatalf("state-coupled Runner accepted unanchored [1,5] without StageSnapshotBuild! row=%+v exists=%v err=%v", row, exists, err)
		}

		// (b) Hash-mismatched StageSnapshotBuild -> MUST return error and NOT advance!
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 5, common.Hash{0xDE, 0xAD}); err != nil {
			t.Fatal(err)
		}
		if err := writeEventLogBuildStageMonotonicForDir(db, dir, m); err == nil {
			t.Fatal("expected default writer to reject hash-mismatched StageSnapshotBuild")
		}
		if err := runner.reconcileEventLogBuildStage(m); err == nil {
			t.Fatal("expected state-coupled Runner to reject hash-mismatched StageSnapshotBuild")
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || exists {
			t.Fatalf("expected stage absent after hash-mismatched StageSnapshotBuild, got row=%+v exists=%v err=%v", row, exists, err)
		}

		// (c) Positive control: valid hash-verified StageSnapshotBuild at block 5 advances cleanly to 10!
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 5, hashes[5]); err != nil {
			t.Fatal(err)
		}
		if err := writeEventLogBuildStageMonotonicForDir(db, dir, m); err != nil {
			t.Fatalf("default writer with valid StageSnapshotBuild(5): %v", err)
		}
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != 10 {
			t.Fatalf("expected StageSnapshotEventLogBuild=10 under valid legacy authority, got row=%+v exists=%v err=%v", row, exists, err)
		}
	})

	// R15-P2-01 (Codex + Gemini catch):
	// (a) Overlapping Cleanup A & Cleanup B: A syncing D then pausing before
	//     clear MUST NOT clear B's newer failed-sync obligation/FD.
	// (b) Concurrent clear during FD sync MUST defer os.File.Close until the
	//     in-flight FD sync releases its refcounted lease (no fs.ErrClosed and
	//     no zombie pending re-insertion!).
	t.Run("r15_p2_01_concurrent_dir_sync_gen_token_and_refcounted_fd_lease", func(t *testing.T) {
		// (a) Generation-token protection across overlapping sync A & failed sync B.
		t.Run("overlapping_sync_preserves_newer_obligation", func(t *testing.T) {
			dir := t.TempDir()
			sub := filepath.Join(dir, "sub")
			if err := os.MkdirAll(sub, 0o755); err != nil {
				t.Fatal(err)
			}
			canonRoot, err := resolveSnapshotRootStrict(dir)
			if err != nil {
				t.Fatal(err)
			}
			canonSub := filepath.Join(canonRoot, "sub")
			// Seed initial obligation gen=G1.
			recordPendingDeletedDirSync(canonRoot, canonSub)
			injectedNewer := false
			prevHook := testAfterDirSyncBeforeClearHook
			testAfterDirSyncBeforeClearHook = func(r, d string) {
				if !injectedNewer && r == canonRoot && d == canonSub {
					injectedNewer = true
					// Cleanup B fails sync for a newer unlink in sub -> bumps gen to G2!
					recordPendingDeletedDirSync(canonRoot, canonSub)
				}
			}
			_, flushErr := flushDeletedDirsWithSyncTracking(canonRoot, map[string]struct{}{canonSub: {}}, nil, syncSnapshotDir)
			testAfterDirSyncBeforeClearHook = prevHook
			if flushErr != nil || !injectedNewer {
				t.Fatalf("expected Cleanup A flush to complete after hook fired: injected=%v err=%v", injectedNewer, flushErr)
			}
			// Cleanup B's newer obligation MUST STILL BE PENDING!
			if !hasPendingDeletedDirSync(canonRoot, canonSub) {
				t.Fatal("Cleanup A cleared Cleanup B's newer pending deleted-dir sync obligation!")
			}
			// Subsequent flush clears B's obligation cleanly.
			if _, err := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, syncSnapshotDir); err != nil {
				t.Fatalf("subsequent retry flush: %v", err)
			}
			if hasPendingDeletedDirSync(canonRoot, canonSub) {
				t.Fatal("expected subsequent retry flush to clear B's obligation")
			}
		})

		// (b) Gemini catch: concurrent clear during FD sync MUST NOT close savedFD
		// out from under the active FD sync or leave a zombie entry / leaked FD!
		t.Run("concurrent_clear_during_fd_sync_defers_close_no_zombie", func(t *testing.T) {
			dir := t.TempDir()
			sub := filepath.Join(dir, "sub")
			if err := os.MkdirAll(sub, 0o755); err != nil {
				t.Fatal(err)
			}
			canonRoot, err := resolveSnapshotRootStrict(dir)
			if err != nil {
				t.Fatal(err)
			}
			canonSub := filepath.Join(canonRoot, "sub")
			subInfo, err := os.Lstat(canonSub)
			if err != nil {
				t.Fatal(err)
			}
			pendingDeletedDirSyncs.mu.Lock()
			beforeOpenFDs := pendingDeletedDirSyncs.openFDs
			pendingDeletedDirSyncs.mu.Unlock()
			recordPendingDeletedDirSyncWithInfo(canonRoot, map[string]os.FileInfo{canonSub: subInfo}, canonSub)
			// Rename sub -> sub-moved so retry takes the retained-FD sync path!
			if err := os.Rename(canonSub, filepath.Join(canonRoot, "sub-moved")); err != nil {
				t.Fatal(err)
			}
			clearedConcurrently := false
			var fdSyncErr error
			prevFDHook := syncPendingDeletedDirFDHook
			prevDuringHook := testDuringPendingDirFDSyncHook
			testDuringPendingDirFDSyncHook = func(r, d string) {
				if !clearedConcurrently && r == canonRoot && d == canonSub {
					clearedConcurrently = true
					// Concurrent flusher clears the registry entry while Flusher 1
					// holds the refcounted FD lease!
					clearPendingDeletedDirSync(canonRoot, canonSub)
				}
			}
			syncPendingDeletedDirFDHook = func(f *os.File) error {
				fdSyncErr = f.Sync()
				return fdSyncErr
			}
			_, flushErr := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, syncSnapshotDir)
			testDuringPendingDirFDSyncHook = prevDuringHook
			syncPendingDeletedDirFDHook = prevFDHook
			if !clearedConcurrently {
				t.Fatal("expected testDuringPendingDirFDSyncHook to fire")
			}
			if fdSyncErr != nil {
				t.Fatalf("savedFD was closed while in-flight FD sync was using it! err=%v", fdSyncErr)
			}
			if flushErr != nil {
				t.Fatalf("expected concurrent FD sync flush to finish cleanly, got: %v", flushErr)
			}
			if hasPendingDeletedDirSync(canonRoot, canonSub) {
				t.Fatal("concurrent FD sync left a zombie pending deleted-dir entry!")
			}
			pendingDeletedDirSyncs.mu.Lock()
			openFDs := pendingDeletedDirSyncs.openFDs
			pendingDeletedDirSyncs.mu.Unlock()
			if openFDs != beforeOpenFDs {
				t.Fatalf("expected open pending-deleted-dir FDs to return to %d after refcounted release, got %d", beforeOpenFDs, openFDs)
			}
		})
	})

	// R15-P2-02: Event compaction MUST preserve carried-over Retired multiplicity
	// across BOTH publishEventLogCompactionManifestWithPendingTrimRefs AND
	// trimUnlinkedEventLogRetiredManifestWithRefsAndRetry, AND retired_metadata_gc
	// MUST check exact retired multiset equality after reconciliation!
	t.Run("r15_p2_02_event_compaction_preserves_retired_multiplicity_and_gc_multiset_check", func(t *testing.T) {
		dir := t.TempDir()
		cache := NewChainFreezerVerificationCache(dir)
		addr := common.BytesToAddress(eventLogTestAddress(0xE1))
		var evRefs []SegmentRef
		for seg := uint64(0); seg < 2; seg++ {
			from, to := seg*5+1, seg*5+5
			var rows []EventLog
			for b := from; b <= to; b++ {
				var txH, blkH common.Hash
				binary.BigEndian.PutUint64(txH[24:], b*10)
				binary.BigEndian.PutUint64(blkH[24:], b)
				rows = append(rows, EventLog{
					BlockNum: b, BlockHash: blkH, TxHash: txH, Address: addr,
					Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Data: []byte("m")},
				})
			}
			ev, idx := buildV4TestPairForCompactor(t, dir, from, to, common.Hash{byte(0xE1 + seg)}, rows)
			evRefs = append(evRefs, ev, idx)
			if err := cache.recordTrustedEventLogs(dir, idx, []SegmentRef{ev}); err != nil {
				t.Fatal(err)
			}
		}
		dupHist := SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
			FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.seg",
			Size: 8, Checksum: checksumBytes([]byte("dup-hist")),
		}
		mInit := NewManifest(1, 10, evRefs)
		// Carry 10 identical duplicate history retired rows!
		for i := 0; i < 10; i++ {
			mInit.Retired = append(mInit.Retired, dupHist)
		}
		if err := PublishManifest(dir, mInit); err != nil {
			t.Fatal(err)
		}
		// (a) CompactEventLogs (DeferRetiredTrim=true) MUST preserve all 10 carried-over duplicates!
		res1, err := CompactEventLogs(dir, EventLogCompactionConfig{
			TargetBlocks: 10, MaxSourceSegments: 2, VerificationCache: cache, DeferRetiredTrim: true,
		})
		if err != nil || !res1.Compacted || len(res1.UnlinkedRefs) != 4 {
			t.Fatalf("CompactEventLogs: res=%+v err=%v", res1, err)
		}
		afterCompact, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		histCount := 0
		for _, r := range afterCompact.Retired {
			if r == dupHist {
				histCount++
			}
		}
		if histCount != 10 {
			t.Fatalf("publishEventLogCompactionManifest collapsed carried-over duplicates: got %d, want 10", histCount)
		}
		// (b) trimUnlinkedEventLogRetiredManifestWithRefsAndRetry MUST ALSO preserve all 10 duplicates!
		unlinkedMap := make(map[string]SegmentRef, len(res1.UnlinkedRefs))
		unlinkedPaths := make(map[string]struct{}, len(res1.UnlinkedRefs))
		for _, r := range res1.UnlinkedRefs {
			unlinkedMap[r.Path] = r
			unlinkedPaths[r.Path] = struct{}{}
		}
		trimmed, retryable, err := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, unlinkedPaths, unlinkedMap)
		if err != nil || trimmed != 4 || len(retryable) != 0 {
			t.Fatalf("trimUnlinkedEventLogRetiredManifestWithRefsAndRetry: trimmed=%d retryable=%v err=%v", trimmed, retryable, err)
		}
		afterTrim, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		histCount = 0
		for _, r := range afterTrim.Retired {
			if r == dupHist {
				histCount++
			}
		}
		if histCount != 10 {
			t.Fatalf("trimUnlinkedEventLogRetiredManifest collapsed carried-over duplicates: got %d, want 10", histCount)
		}
		// (c) segmentRefMultisetsEqual rejects same-length different multisets!
		refA := dupHist
		refB := dupHist
		refB.Path = "history/state-domain-change-2-2.seg"
		if segmentRefMultisetsEqual([]SegmentRef{refA, refA, refB}, []SegmentRef{refA, refB, refB}) {
			t.Fatal("segmentRefMultisetsEqual falsely matched [A,A,B] with [A,B,B]")
		}
		if !segmentRefMultisetsEqual([]SegmentRef{refA, refB, refA}, []SegmentRef{refA, refA, refB}) {
			t.Fatal("segmentRefMultisetsEqual failed to match equal multisets")
		}
	})

	// R15-P2-03: Partial event-compaction cleanup/sync errors after manifest
	// publication MUST return partial committed result with all unlinked refs,
	// and Runner.tryCompactEventLogs MUST merge them into pending retry state
	// and keep eventLogCompactIdleGen == 0 until trim succeeds!
	t.Run("r15_p2_03_partial_event_cleanup_and_trim_errors_preserve_deletion_proofs", func(t *testing.T) {
		dir := t.TempDir()
		cache := NewChainFreezerVerificationCache(dir)
		addr := common.BytesToAddress(eventLogTestAddress(0xE2))
		var refs []SegmentRef
		for seg := uint64(0); seg < 2; seg++ {
			from, to := seg*5+1, seg*5+5
			var rows []EventLog
			for b := from; b <= to; b++ {
				var txH, blkH common.Hash
				binary.BigEndian.PutUint64(txH[24:], b*10)
				binary.BigEndian.PutUint64(blkH[24:], b)
				rows = append(rows, EventLog{
					BlockNum: b, BlockHash: blkH, TxHash: txH, Address: addr,
					Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Data: []byte("p203")},
				})
			}
			ev, idx := buildV4TestPairForCompactor(t, dir, from, to, common.Hash{byte(0xE2 + seg)}, rows)
			refs = append(refs, ev, idx)
			if err := cache.recordTrustedEventLogs(dir, idx, []SegmentRef{ev}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := NewAggregator(dir).Integrate(1, 10, refs); err != nil {
			t.Fatal(err)
		}
		runner := NewRunner(&coldBuilderChain{db: rawdb.NewMemoryChainDB()}, Config{
			Dir: dir, Enabled: true, BuildEventLogs: true, CompactEventLogs: true,
			EventLogCompaction: EventLogCompactionConfig{
				TargetBlocks: 10, MaxSourceSegments: 2, VerificationCache: cache,
			},
		})
		// Inject failure on log/ dir sync ONLY during post-publish cleanup (after
		// manifest publication has already succeeded and files have been unlinked)!
		canonLog := canonicalSnapshotPath(filepath.Join(dir, "log"))
		errLogSync := errors.New("injected post-unlink log/ dir sync failure")
		manifestPublished := false
		prevPost := testWriteManifestPostRenameSyncHook
		prevSync := syncSnapshotOutputDirHook
		testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
			manifestPublished = true
			return syncSnapshotDir(syncTarget)
		}
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			if manifestPublished && canonicalSnapshotPath(syncTarget) == canonLog {
				return errLogSync
			}
			return syncSnapshotDir(syncTarget)
		}
		// Run idle compaction (busy=false): manifest publishes, all 4 obsolete
		// files are unlinked, then log/ dir sync fails -> CompactEventLogs MUST
		// return the partial committed result (Compacted=true, 4 UnlinkedRefs)
		// alongside errLogSync, and tryCompactEventLogs MUST merge all 4 proofs
		// into pendingEventLogRetiredTrimRefs with eventLogCompactIdleGen == 0!
		evRes1, didWork1, err1 := runner.tryCompactEventLogs(ctx, false)
		testWriteManifestPostRenameSyncHook = prevPost
		syncSnapshotOutputDirHook = prevSync
		if !manifestPublished {
			t.Fatal("expected compaction manifest to publish")
		}
		if !errors.Is(err1, errLogSync) {
			t.Fatalf("expected injected post-unlink log/ dir sync error, got: %v", err1)
		}
		if !didWork1 || !evRes1.Compacted || len(evRes1.UnlinkedRefs) != 4 {
			t.Fatalf("expected partial committed result with 4 UnlinkedRefs on cleanup sync error, got didWork=%v res=%+v err=%v", didWork1, evRes1, err1)
		}
		if len(runner.compactionBudget.pendingEventLogRetiredTrimRefs) != 4 {
			t.Fatalf("expected all 4 unlinked refs preserved in runner pending trim state, got %d", len(runner.compactionBudget.pendingEventLogRetiredTrimRefs))
		}
		if runner.compactionBudget.eventLogCompactIdleGen != 0 {
			t.Fatalf("expected eventLogCompactIdleGen == 0 while pending trims remain, got %d", runner.compactionBudget.eventLogCompactIdleGen)
		}
		// Now sync recovers -> next idle tryCompactEventLogs trims all 4 cleanly and sets idleGen!
		evRes2, _, err2 := runner.tryCompactEventLogs(ctx, false)
		if err2 != nil {
			t.Fatalf("tryCompactEventLogs(recovery): %v", err2)
		}
		if evRes2.RetiredTrimmed != 4 || len(runner.compactionBudget.pendingEventLogRetiredTrimRefs) != 0 || runner.compactionBudget.eventLogCompactIdleGen == 0 {
			t.Fatalf("expected recovery pass to trim all 4 retired refs and settle idleGen, got res=%+v pending=%d idleGen=%d",
				evRes2, len(runner.compactionBudget.pendingEventLogRetiredTrimRefs), runner.compactionBudget.eventLogCompactIdleGen)
		}
	})

	// R15-P2-04: Documented external storage tier symlinks (`state-snapshots/log ->
	// /cold/log` and `state-snapshots/history -> /cold/history`) MUST succeed across
	// event-log retired trim, ordinary retired_metadata_gc, AND staged publication
	// retention checks (syncing the authenticated physical dir, NOT rejecting the symlink)!
	t.Run("r15_p2_04_documented_external_tier_symlinks_log_and_history_retirement", func(t *testing.T) {
		dir := t.TempDir()
		extLog := t.TempDir()
		extHist := t.TempDir()
		if err := os.Symlink(extLog, filepath.Join(dir, "log")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		if err := os.Symlink(extHist, filepath.Join(dir, "history")); err != nil {
			t.Fatal(err)
		}

		// (a) Event-log compaction + retired trim under documented `log -> extLog` tier symlink!
		cache := NewChainFreezerVerificationCache(dir)
		addr := common.BytesToAddress(eventLogTestAddress(0xE3))
		var evRefs []SegmentRef
		for seg := uint64(0); seg < 2; seg++ {
			from, to := seg*5+1, seg*5+5
			var rows []EventLog
			for b := from; b <= to; b++ {
				var txH, blkH common.Hash
				binary.BigEndian.PutUint64(txH[24:], b*10)
				binary.BigEndian.PutUint64(blkH[24:], b)
				rows = append(rows, EventLog{
					BlockNum: b, BlockHash: blkH, TxHash: txH, Address: addr,
					Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Data: []byte("tier")},
				})
			}
			ev, idx := buildV4TestPairForCompactor(t, dir, from, to, common.Hash{byte(0xE3 + seg)}, rows)
			evRefs = append(evRefs, ev, idx)
			if err := cache.recordTrustedEventLogs(dir, idx, []SegmentRef{ev}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := NewAggregator(dir).Integrate(1, 10, evRefs); err != nil {
			t.Fatal(err)
		}
		resEv, err := CompactEventLogs(dir, EventLogCompactionConfig{
			TargetBlocks: 10, MaxSourceSegments: 2, VerificationCache: cache, DeferRetiredTrim: false,
		})
		if err != nil || !resEv.Compacted || resEv.RetiredTrimmed != 4 || len(resEv.RetryableRetiredTrimRefs) != 0 {
			t.Fatalf("expected documented log/ tier symlink event compaction + immediate trim to trim all 4 cleanly, got res=%+v err=%v", resEv, err)
		}

		// (b) Ordinary retired_metadata_gc AND staged publication retention under
		// documented `history -> extHist` tier symlink!
		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		chainID := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xE3}).Hex()}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xE3}, NetworkID: 1,
			SourceID: [32]byte{0xE3, 1}, TargetID: [32]byte{0xE3, 2},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		defer historyStagingRetention.Delete(historyStagingRetentionKey(dir))

		missingTrio := []SegmentRef{
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.seg", Size: 8, Checksum: checksumBytes([]byte("ext-s"))},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.idx", Size: 8, Checksum: checksumBytes([]byte("ext-i"))},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 1, Path: "history/state-domain-change-1-1.kv", Size: 8, Checksum: checksumBytes([]byte("ext-k"))},
		}
		mHist := NewManifestForChain(0, 0, nil, chainID)
		mHist.Generation = resEv.Generation + 1
		mHist.Retired = missingTrio
		if err := PublishManifest(dir, mHist); err != nil {
			t.Fatal(err)
		}
		canonExtHist := canonicalSnapshotPath(extHist)
		syncedExtHist := false
		fs := retiredMetadataOS
		fs.syncDir = func(syncTarget string) error {
			if canonicalSnapshotPath(syncTarget) == canonExtHist {
				syncedExtHist = true
			}
			return syncSnapshotDir(syncTarget)
		}
		runner := NewRunner(&coldBuilderChain{db: rawdb.NewMemoryChainDB()}, Config{Dir: dir, Enabled: true})
		updated, sweep, err := runner.integrateWithRetiredMetadataSweepFS(ctx, NewAggregator(dir), 0, 0, nil, mHist, fs)
		if err != nil {
			t.Fatalf("integrateWithRetiredMetadataSweepFS(ext history tier): %v", err)
		}
		if sweep.Removed != 3 || len(updated.Retired) != 0 || !syncedExtHist {
			t.Fatalf("expected documented history/ tier symlink GC to sync extHist (%v) and remove 3 retired rows, got sweep=%+v rem=%d", syncedExtHist, sweep, len(updated.Retired))
		}
		// Staged publication retention check directly against documented history/ tier symlink!
		binding := &historyStagingRetentionBinding{manager: staging, ready: true}
		binding.readyAtomic.Store(true)
		nextEmpty := NewManifestForChain(0, 0, nil, chainID)
		nextEmpty.Generation = updated.Generation + 1
		if err := checkStagedPublicationRetiredRetention(dir, mHist, nextEmpty, binding); err != nil {
			t.Fatalf("checkStagedPublicationRetiredRetention rejected documented history/ tier symlink: %v", err)
		}
	})

	// R15-P2-05: Exported BuildEventLogV4/V5/V6SegmentFromChain MUST retain outer
	// pendingOutputScope through replay snapshot close AND final terminal anchor
	// validation, reclaiming newly created files on failure!
	t.Run("r15_p2_05_exported_v4_v5_v6_chain_builders_reclaim_on_final_anchor_failure", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			build func(*rawdb.ChainDB, string, string, uint64, uint64) (SegmentRef, error)
		}{
			{"v4", BuildEventLogV4SegmentFromChain},
			{"v5", BuildEventLogV5SegmentFromChain},
			{"v6", BuildEventLogV6SegmentFromChain},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				db := rawdb.NewMemoryChainDB()
				defer db.Close()
				h1 := writeColdBuilderCanonicalBlock(t, db, 1)
				_ = h1
				if err := PublishManifest(dir, NewManifest(0, 0, nil)); err != nil {
					t.Fatal(err)
				}
				historyReadLeaseGate.RLock()
				readerHeld := true
				defer func() {
					if readerHeld {
						historyReadLeaseGate.RUnlock()
					}
				}()
				prevAnchorHook := testBeforeAnchoredChainRecheckHook
				changed := false
				testBeforeAnchoredChainRecheckHook = func(to uint64) {
					if !changed && to == 1 {
						changed = true
						// Mutate canonical block 1 hash right before final anchor recheck!
						_ = rawdb.WriteBlock(db, aggregatorTestBlock(1))
					}
				}
				_, err := tc.build(db, dir, "", 1, 1)
				testBeforeAnchoredChainRecheckHook = prevAnchorHook
				if !changed || err == nil || !strings.Contains(err.Error(), "terminal changed") {
					t.Fatalf("expected %s chain builder to fail on final terminal anchor change: changed=%v err=%v", tc.name, changed, err)
				}
				if got := pendingAbandonedBuiltOutputCount(dir); got != 1 {
					t.Fatalf("expected %s failed chain builder to hand created file to abandoned cleanup queue, got %d", tc.name, got)
				}
				historyReadLeaseGate.RUnlock()
				readerHeld = false
				drainAbandonedBuiltOutputs(dir)
				logEntries, _ := os.ReadDir(filepath.Join(dir, "log"))
				if len(logEntries) != 0 {
					t.Fatalf("expected %s failed chain builder to reclaim created file after drain, remaining=%d", tc.name, len(logEntries))
				}
			})
		}
	})

	// R15-P2-06: Abandoned-output batch cleanup MUST use O(1) file-identity index
	// (NOT O(Q*R) linear scans) AND bounded O(1) Phase-3 generation checks
	// (NOT O(Q*P) published-generation re-probes/re-hashes)!
	t.Run("r15_p2_06_abandoned_batch_o1_alias_index_and_bounded_pub_stamp_probes", func(t *testing.T) {
		const P, R, Q = 10, 20, 20
		for _, noCTime := range []bool{false, true} {
			t.Run(fmt.Sprintf("noCTime=%v", noCTime), func(t *testing.T) {
				if noCTime {
					prev := testForceNoChangeTime.Swap(true)
					defer testForceNoChangeTime.Store(prev)
				}
				dir := t.TempDir()
				var activeRefs []SegmentRef
				for i := 0; i < R; i++ {
					ext := t.TempDir()
					tier := fmt.Sprintf("prot-%02d", i)
					if err := os.Symlink(ext, filepath.Join(dir, tier)); err != nil {
						t.Skipf("symlink unsupported: %v", err)
					}
					payload := []byte(fmt.Sprintf("p206-prot-%02d", i))
					if err := os.WriteFile(filepath.Join(ext, "shared.json"), payload, 0o644); err != nil {
						t.Fatal(err)
					}
					activeRefs = append(activeRefs, SegmentRef{
						Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
						FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1),
						Path: fmt.Sprintf("%s/shared.json", tier), Size: uint64(len(payload)), Checksum: checksumBytes(payload),
					})
				}
				if err := PublishManifest(dir, NewManifest(1, R, activeRefs)); err != nil {
					t.Fatal(err)
				}
				// Create P retained published generations in published/manifests!
				pubDir := filepath.Join(dir, SnapshotPublishedDir)
				if err := os.MkdirAll(pubDir, 0o755); err != nil {
					t.Fatal(err)
				}
				for g := 1; g <= P; g++ {
					mg := NewManifest(1, R, activeRefs[:1])
					mg.Generation = uint64(g)
					raw, mErr := json.Marshal(mg)
					if mErr != nil {
						t.Fatal(mErr)
					}
					dig, _ := snapshotChecksumDigest(checksumBytes(raw))
					if err := os.WriteFile(filepath.Join(pubDir, fmt.Sprintf("manifest-%020d-%s.json", g, dig)), raw, 0o644); err != nil {
						t.Fatal(err)
					}
				}
				historyReadLeaseGate.RLock()
				for i := 0; i < Q; i++ {
					ext := t.TempDir()
					tier := fmt.Sprintf("cand-%02d", i)
					if err := os.Symlink(ext, filepath.Join(dir, tier)); err != nil {
						historyReadLeaseGate.RUnlock()
						t.Fatal(err)
					}
					rel := fmt.Sprintf("%s/shared.json", tier)
					data := []byte(fmt.Sprintf("p206-cand-%02d", i))
					tmp := filepath.Join(dir, fmt.Sprintf(".p206-%02d.tmp", i))
					if err := os.WriteFile(tmp, data, 0o644); err != nil {
						historyReadLeaseGate.RUnlock()
						t.Fatal(err)
					}
					out, err := installImmutableSnapshotFile(dir, rel, tmp, uint64(len(data)), checksumBytes(data), nil)
					if err != nil || !out.Created {
						historyReadLeaseGate.RUnlock()
						t.Fatalf("install %s: out=%+v err=%v", rel, out, err)
					}
					reclaimUnreferencedBuiltOutcome(dir, nil, SegmentRef{Path: rel, Size: uint64(len(data)), Checksum: checksumBytes(data)}, out)
				}
				historyReadLeaseGate.RUnlock()

				beforeAlias := protectedManifestAliasComparisons.Load()
				beforePubProbes := protectedManifestPubStampProbes.Load()
				drainAbandonedBuiltOutputs(dir)
				aliasDelta := protectedManifestAliasComparisons.Load() - beforeAlias
				pubProbeDelta := protectedManifestPubStampProbes.Load() - beforePubProbes
				if got := pendingAbandonedBuiltOutputCount(dir); got != 0 {
					t.Fatalf("expected all %d abandoned outputs reclaimed, remaining=%d", Q, got)
				}
				if aliasDelta > Q {
					t.Fatalf("expected O(1) indexed alias checks (<=%d, NOT Q*R=%d), got %d", Q, Q*R, aliasDelta)
				}
				if pubProbeDelta > P*2 {
					t.Fatalf("expected bounded O(P) published-generation probes (<=%d, NOT Q*P=%d), got %d", P*2, Q*P, pubProbeDelta)
				}
			})
		}
	})

	// R15-P2-07: Routing cleanup (CleanupOrphanRoutingFiles & retired routing)
	// MUST authenticate protected leaves ONCE post-eviction into an O(1) identity
	// set (O(N+M) total, NOT O(N*M) stats/comparisons)!
	t.Run("r15_p2_07_routing_cleanup_linear_leaf_stats_and_o1_alias_checks", func(t *testing.T) {
		const M, N = 40, 40
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
			t.Fatal(err)
		}
		segs := make([]SegmentRef, 0, M)
		for i := 0; i < M; i++ {
			b := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte(fmt.Sprintf("-act-%04d", i))...)
			cs := checksumBytes(b)
			dig, _ := snapshotChecksumDigest(cs)
			rel := fmt.Sprintf("history/storage-routing-%d-%d-%s.route", i+1, i+1, dig)
			if err := os.WriteFile(filepath.Join(dir, rel), b, 0o644); err != nil {
				t.Fatal(err)
			}
			segs = append(segs, SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting,
				FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1), Path: rel,
				Size: uint64(len(b)), Checksum: cs, LookupRoot: checksumBytes([]byte(fmt.Sprintf("act-m-%d", i))),
			})
		}
		if err := PublishManifest(dir, NewManifest(1, M, segs)); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < N; i++ {
			b := append(append([]byte(nil), storageRoutingMagicV2[:]...), []byte(fmt.Sprintf("-orp-%04d", i))...)
			cs := checksumBytes(b)
			dig, _ := snapshotChecksumDigest(cs)
			rel := fmt.Sprintf("history/storage-routing-%d-%d-%s.route", M+i+1, M+i+1, dig)
			if err := os.WriteFile(filepath.Join(dir, rel), b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		beforeLeaf := protectedManifestCacheLeafStats.Load()
		beforeAlias := protectedManifestAliasComparisons.Load()
		res, err := CleanupOrphanRoutingFiles(ctx, dir, 0)
		if err != nil {
			t.Fatalf("CleanupOrphanRoutingFiles: %v", err)
		}
		leafDelta := protectedManifestCacheLeafStats.Load() - beforeLeaf
		aliasDelta := protectedManifestAliasComparisons.Load() - beforeAlias
		if res.Files != N {
			t.Fatalf("expected %d orphan routing files deleted, got %+v", N, res)
		}
		// Pre-eviction (M) + single post-eviction batch (M) = 2*M (NOT N*M = 1,600!)
		if leafDelta > 3*M {
			t.Fatalf("expected O(M+N) protected leaf stats (<=%d, NOT N*M=%d), got %d", 3*M, N*M, leafDelta)
		}
		if aliasDelta > 2*N {
			t.Fatalf("expected O(1) indexed alias checks (<=%d, NOT N*M=%d), got %d", 2*N, N*M, aliasDelta)
		}
	})

	// R15-P2-08: State-coupled event reconciliation MUST short-circuit genuine
	// no-op writes with ZERO historical block reads AND reuse the positively
	// authenticated prefix so N sequential anchored additions do O(N) reads,
	// NOT N(N+1)/2 quadratic ReadBlockRawStrict reads under locks!
	t.Run("r15_p2_08_state_coupled_event_reconcile_noop_zero_reads_and_linear_prefix_reuse", func(t *testing.T) {
		const N = 12
		dir := t.TempDir()
		rawMem := rawdb.NewMemoryDatabase()
		countStore := &r16CountingKVStore{KeyValueStore: rawMem}
		db := rawdb.NewChainDB(countStore, nil)
		defer db.Close()

		hashes := make(map[uint64]common.Hash, N)
		for b := uint64(1); b <= N; b++ {
			hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, N, hashes[N]); err != nil {
			t.Fatal(err)
		}
		chain := &coldBuilderChain{db: db, solidified: N, canonicalHashes: hashes}
		runner := NewRunner(chain, Config{Dir: dir, Enabled: true, BuildEventLogs: true})

		// (a) Advance sequentially k = 1..N in state-coupled mode:
		// Quadratic N(N+1)/2 = 78 historical block reads; O(N) prefix reuse stays <= 3*N!
		countStore.blockGets.Store(0)
		var segs []SegmentRef
		var lastM *Manifest
		for k := uint64(1); k <= N; k++ {
			segs = append(segs,
				SegmentRef{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: k, ToTxNum: k, Path: fmt.Sprintf("log/ev-%d-%d.seg", k, k), SourceBlockHash: hashes[k].Hex()},
				SegmentRef{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: k, ToTxNum: k, Path: fmt.Sprintf("log/ev-%d-%d.idx", k, k)},
			)
			m := NewManifest(0, 0, append([]SegmentRef(nil), segs...))
			m.Generation = k
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			if err := runner.reconcileEventLogBuildStageWithHint(m, false, k-1); err != nil {
				t.Fatalf("reconcile step %d: %v", k, err)
			}
			lastM = m
		}
		seqReads := countStore.blockGets.Load()
		if row, exists, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !exists || row.BlockNum != N {
			t.Fatalf("expected StageSnapshotEventLogBuild=%d, got row=%+v exists=%v err=%v", N, row, exists, err)
		}
		// Each step reads boundary hash (1) + new segment terminal (1) + optional prefix check (0 via canonicalHashes) <= 3*N (vs >78 quadratic!).
		if seqReads > 3*N {
			t.Fatalf("expected O(N) block reads across %d sequential state-coupled advances (<=%d, NOT N(N+1)/2=%d), got %d", N, 3*N, N*(N+1)/2, seqReads)
		}

		// (b) Repeated genuine no-op calls on both default writer AND state-coupled
		// Runner MUST NOT re-read historical prefix segments [1..N-1]!
		countStore.blockGets.Store(0)
		for i := 0; i < 5; i++ {
			if err := writeEventLogBuildStageMonotonicForDir(db, dir, lastM); err != nil {
				t.Fatalf("no-op default writer %d: %v", i, err)
			}
			if err := runner.reconcileEventLogBuildStageWithHint(lastM, true, 0); err != nil {
				t.Fatalf("no-op state-coupled runner %d: %v", i, err)
			}
		}
		// Each no-op call resolves only the single frontier block N boundary hash
		// (never reading the N-1 historical prefix segments: 10 calls <= 15 reads, vs 120+!).
		noopReads := countStore.blockGets.Load()
		if noopReads > 15 {
			t.Fatalf("expected genuine no-op calls not to re-read historical prefix (<=15 boundary lookups across 10 calls, NOT %d), got %d", 10*N, noopReads)
		}
	})
}

// TestStorage11_12_Round17_ComprehensiveVerification covers all 4 final
// Round-17 blocking findings from Codex R16 review (#371):
//   - R16-P1-01: snapshotInstallProgressRows / RestoreSnapshotFromVerifiedManifest
//     must enforce verified StageSnapshotBuild legacy authority (never ^uint64(0)),
//     preserving legacy state-coupled catalog compatibility by deferring
//     StageSnapshotEventLogBuild when no verified state-build boundary exists,
//     while failing closed on uncoupled unanchored manifests, bad anchored hashes,
//     and corrupt/unverified StageSnapshotBuild rows.
//   - R16-P2-01: retry-only pending deleted-dir failure registration must be
//     atomic under pendingDeletedDirSyncs.mu so concurrent clearance never
//     resurrects a zombie obligation (including on renamed/missing directories).
//   - R16-P2-02: routine event compaction must preserve the longest unchanged
//     verified prefix across compaction so repeated batch+compact cycles stay
//     O(M) reads (NOT M(M+1)/2) while still catching tampered/overlapping refs,
//     revoked legacy authority, and tampered stage hashes.
//   - R16-P2-03: checkStagedPublicationRetiredRetention and
//     prepareRetiredMetadataSweepWithFS must deduplicate containing directories
//     in O(1) via snapshotFileIdentitySet (NOT O(D^2) linear os.SameFile loops).
func TestStorage11_12_Round17_ComprehensiveVerification(t *testing.T) {
	ctx := context.Background()

	// R16-P1-01: Verified legacy authority during snapshot installation.
	t.Run("r16_p1_01_snapshot_install_verified_legacy_event_authority", func(t *testing.T) {
		// (a) Full RestoreSnapshotFromVerifiedManifest on a legacy state-coupled
		// catalog containing an unanchored V4 event payload [1,2] + index [1,2]
		// on a fresh target (no StageSnapshotBuild row): restore MUST SUCCEED
		// while deferring/omitting StageSnapshotEventLogBuild!
		t.Run("legacy_state_coupled_fresh_restore_defers_event_stage", func(t *testing.T) {
			dir, identity, _ := writeVerifiableHistoryManifest(t)
			eventRef := writeVerifiableEventLogSegment(t, dir, 1, 2)
			eventIndexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{eventRef}, "")
			if err != nil {
				t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
			}
			manifest, err := LoadProductionManifest(dir)
			if err != nil {
				t.Fatalf("LoadProductionManifest: %v", err)
			}
			unanchored := eventRef
			unanchored.SourceBlockHash = ""
			manifest.Segments = append(manifest.Segments, unanchored, eventIndexRef)
			if err := PublishManifest(dir, manifest); err != nil {
				t.Fatalf("PublishManifest: %v", err)
			}
			restored := rawdb.NewMemoryDatabase()
			result, err := RestoreSnapshotFromVerifiedManifestWithOptions(restored, dir, identity, strictBoundaryOptions(t, restored))
			if err != nil {
				t.Fatalf("expected legacy state-coupled restore without StageSnapshotBuild to succeed, got: %v", err)
			}
			if result.RestoredTxNum != 12 {
				t.Fatalf("RestoredTxNum = %d, want 12", result.RestoredTxNum)
			}
			for _, tc := range []struct {
				stage rawdb.StageID
				want  uint64
			}{
				{stage: rawdb.StageSnapshotInstall, want: 12},
				{stage: rawdb.StageSnapshotHistory, want: 12},
				{stage: rawdb.StageSnapshotAccessor, want: 12},
				{stage: rawdb.StageHeaders, want: 2},
			} {
				if got, ok, err := rawdb.ReadStageProgress(restored, tc.stage); err != nil || !ok || got != tc.want {
					t.Fatalf("%s progress = %d ok=%v err=%v, want %d", tc.stage, got, ok, err, tc.want)
				}
			}
			// Critically: StageSnapshotEventLogBuild MUST be omitted without
			// hash-verified StageSnapshotBuild authority!
			if got, ok, err := rawdb.ReadStageProgress(restored, rawdb.StageSnapshotEventLogBuild); err != nil || ok {
				t.Fatalf("StageSnapshotEventLogBuild = %d ok=%v err=%v, want absent without verified StageSnapshotBuild", got, ok, err)
			}
		})

		// (b) Legacy state-coupled catalog WITH verified StageSnapshotBuild publishes
		// StageSnapshotEventLogBuild capped by restored HEAD; corrupt StageSnapshotBuild
		// or bad anchored ref fails closed; uncoupled unanchored fails closed.
		t.Run("verified_legacy_authority_head_cap_and_fail_closed_checks", func(t *testing.T) {
			dir := t.TempDir()
			ev12 := writeVerifiableEventLogSegment(t, dir, 1, 2)
			idx12, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ev12}, "")
			if err != nil {
				t.Fatal(err)
			}
			ev34 := writeVerifiableEventLogSegment(t, dir, 3, 4)
			idx34, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ev34}, "")
			if err != nil {
				t.Fatal(err)
			}
			unanchored12 := ev12
			unanchored12.SourceBlockHash = ""
			unanchored34 := ev34
			unanchored34.SourceBlockHash = ""

			makeCoupled := func(segs ...SegmentRef) *Manifest {
				m := NewManifest(1, 10, segs)
				m.LatestStateTxNum = 10
				return m
			}

			// (1) Legacy state-coupled + verified StageSnapshotBuild=2 + HEAD=2 -> publishes 2.
			db1 := rawdb.NewMemoryDatabase()
			h2 := seedVerifiableEventLogSourceBoundary(t, db1, 2)
			head2 := rawdb.NewStateCommitmentHead()
			head2.BlockNum = 2
			head2.BlockHash = h2
			head2.TxNum = 10
			if err := rawdb.WriteStateCommitmentHead(db1, head2); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(db1, rawdb.StageSnapshotBuild, 2, h2); err != nil {
				t.Fatal(err)
			}
			if _, err := WriteSnapshotInstallProgress(db1, makeCoupled(unanchored12, idx12)); err != nil {
				t.Fatalf("WriteSnapshotInstallProgress with verified StageSnapshotBuild=2: %v", err)
			}
			if row, ok, err := rawdb.ReadStageProgressRow(db1, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || row.BlockNum != 2 || !row.HasBlockHash || row.BlockHash != h2 {
				t.Fatalf("StageSnapshotEventLogBuild = %+v ok=%v err=%v, want block 2 hash %x", row, ok, err, h2)
			}

			// (2) Restored HEAD cap still caps StageSnapshotEventLogBuild at HEAD=2
			// even when StageSnapshotBuild=4 is verified.
			db2 := rawdb.NewMemoryDatabase()
			seedVerifiableEventLogSourceBoundary(t, db2, 2)
			h4 := seedVerifiableEventLogSourceBoundary(t, db2, 4)
			if err := rawdb.WriteStateCommitmentHead(db2, head2); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(db2, rawdb.StageSnapshotBuild, 4, h4); err != nil {
				t.Fatal(err)
			}
			if _, err := WriteSnapshotInstallProgress(db2, makeCoupled(unanchored12, idx12, unanchored34, idx34)); err != nil {
				t.Fatalf("WriteSnapshotInstallProgress with HEAD=2 cap: %v", err)
			}
			if got, ok, err := rawdb.ReadStageProgress(db2, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || got != 2 {
				t.Fatalf("expected HEAD cap at 2, got %d ok=%v err=%v", got, ok, err)
			}

			// (3) Mixed legacy [1,2] (no StageSnapshotBuild) + BAD anchored [3,4] MUST FAIL CLOSED!
			db3 := rawdb.NewMemoryDatabase()
			seedVerifiableEventLogSourceBoundary(t, db3, 2)
			seedVerifiableEventLogSourceBoundary(t, db3, 4)
			badAnchored34 := ev34
			badAnchored34.SourceBlockHash = common.Hash{0xee}.Hex()
			if _, err := WriteSnapshotInstallProgress(db3, makeCoupled(unanchored12, idx12, badAnchored34, idx34)); err == nil || !strings.Contains(err.Error(), "does not match canonical") {
				t.Fatalf("expected bad anchored ref in legacy state-coupled manifest to fail closed, got: %v", err)
			}

			// (4) Corrupt / non-hash-bound StageSnapshotBuild row MUST FAIL CLOSED!
			db4 := rawdb.NewMemoryDatabase()
			seedVerifiableEventLogSourceBoundary(t, db4, 2)
			if err := rawdb.WriteStageProgress(db4, rawdb.StageSnapshotBuild, 2); err != nil {
				t.Fatal(err)
			}
			if _, err := WriteSnapshotInstallProgress(db4, makeCoupled(unanchored12, idx12)); err == nil {
				t.Fatal("expected non-hash-bound StageSnapshotBuild row to fail closed")
			}

			// (5) Uncoupled manifest (LatestStateTxNum=0, VisibleTxEnd=0) with unanchored
			// event ref MUST FAIL CLOSED even if StageSnapshotBuild=2 is verified!
			db5 := rawdb.NewMemoryDatabase()
			h5 := seedVerifiableEventLogSourceBoundary(t, db5, 2)
			if err := rawdb.WriteStageProgressWithHash(db5, rawdb.StageSnapshotBuild, 2, h5); err != nil {
				t.Fatal(err)
			}
			uncoupled := NewManifest(0, 0, []SegmentRef{unanchored12, idx12})
			if _, err := WriteSnapshotInstallProgress(db5, uncoupled); err == nil || !strings.Contains(err.Error(), "canonical boundary unavailable") {
				t.Fatalf("expected uncoupled unanchored manifest to fail closed, got: %v", err)
			}
		})
	})

	// R16-P2-01: Retry-only failure registration must be atomic under
	// pendingDeletedDirSyncs.mu so concurrent clearance never resurrects a
	// zombie entry (especially on the renamed-directory retained-FD path).
	t.Run("r16_p2_01_retry_only_failure_atomic_no_zombie_resurrection", func(t *testing.T) {
		t.Run("renamed_dir_concurrent_clear_before_retry_record_no_zombie", func(t *testing.T) {
			dir := t.TempDir()
			sub := filepath.Join(dir, "sub")
			if err := os.MkdirAll(sub, 0o755); err != nil {
				t.Fatal(err)
			}
			canonRoot, err := resolveSnapshotRootStrict(dir)
			if err != nil {
				t.Fatal(err)
			}
			canonSub := filepath.Join(canonRoot, "sub")
			subInfo, err := os.Lstat(canonSub)
			if err != nil {
				t.Fatal(err)
			}
			pendingDeletedDirSyncs.mu.Lock()
			beforeOpenFDs := pendingDeletedDirSyncs.openFDs
			pendingDeletedDirSyncs.mu.Unlock()

			// Seed G1 with a retained FD, then rename sub -> sub-moved so
			// path-based retries cannot re-open a descriptor if resurrected!
			recordPendingDeletedDirSyncWithInfo(canonRoot, map[string]os.FileInfo{canonSub: subInfo}, canonSub)
			if err := os.Rename(canonSub, filepath.Join(canonRoot, "sub-moved")); err != nil {
				t.Fatal(err)
			}

			errInjected := errors.New("injected flusher-A retained-FD sync failure")
			var flusherACalls atomic.Int32
			clearedByFlusherB := false
			var flusherBErr error

			prevFDHook := syncPendingDeletedDirFDHook
			prevRetryHook := testBeforeRetryDirFailureRecordHook
			syncPendingDeletedDirFDHook = func(f *os.File) error {
				if flusherACalls.Add(1) == 1 {
					return errInjected // Flusher A fails retained-FD sync!
				}
				return f.Sync() // Flusher B succeeds!
			}
			testBeforeRetryDirFailureRecordHook = func(r, d string) {
				if !clearedByFlusherB && r == canonRoot && d == canonSub {
					clearedByFlusherB = true
					// Flusher B runs to completion right before Flusher A records
					// its retry-only failure: syncs savedFD + parent and clears G1!
					_, flusherBErr = flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, syncSnapshotDir)
				}
			}
			_, flusherAErr := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, syncSnapshotDir)
			testBeforeRetryDirFailureRecordHook = prevRetryHook
			syncPendingDeletedDirFDHook = prevFDHook

			if !clearedByFlusherB {
				t.Fatal("expected testBeforeRetryDirFailureRecordHook to fire")
			}
			if flusherBErr != nil {
				t.Fatalf("expected Flusher B to succeed and clear G1, got: %v", flusherBErr)
			}
			if flusherAErr != nil {
				t.Fatalf("expected Flusher A to observe G1 already cleared and return nil, got: %v", flusherAErr)
			}
			if hasPendingDeletedDirSync(canonRoot, canonSub) {
				t.Fatal("retry-only failure resurrected a zombie pending deleted-dir entry after concurrent clear!")
			}
			pendingDeletedDirSyncs.mu.Lock()
			afterOpenFDs := pendingDeletedDirSyncs.openFDs
			pendingDeletedDirSyncs.mu.Unlock()
			if afterOpenFDs != beforeOpenFDs {
				t.Fatalf("expected open pending-deleted-dir FDs to return to %d, got %d", beforeOpenFDs, afterOpenFDs)
			}
			// Subsequent flush MUST succeed (no permanent savedFD==nil zombie error!).
			if _, err := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, syncSnapshotDir); err != nil {
				t.Fatalf("subsequent retry flush after concurrent clear failed: %v", err)
			}
		})

		t.Run("newer_gen_still_reports_failure_without_overwriting", func(t *testing.T) {
			dir := t.TempDir()
			sub := filepath.Join(dir, "sub")
			if err := os.MkdirAll(sub, 0o755); err != nil {
				t.Fatal(err)
			}
			canonRoot, err := resolveSnapshotRootStrict(dir)
			if err != nil {
				t.Fatal(err)
			}
			canonSub := filepath.Join(canonRoot, "sub")
			pendingDeletedDirSyncs.mu.Lock()
			beforeOpenFDs := pendingDeletedDirSyncs.openFDs
			pendingDeletedDirSyncs.mu.Unlock()

			recordPendingDeletedDirSync(canonRoot, canonSub)
			errTransient := errors.New("transient sync error")
			var bumpedGen uint64
			bumped := false
			prevRetryHook := testBeforeRetryDirFailureRecordHook
			testBeforeRetryDirFailureRecordHook = func(r, d string) {
				if !bumped && r == canonRoot && d == canonSub {
					bumped = true
					recordPendingDeletedDirSync(canonRoot, canonSub)
					bumpedGen, _ = observePendingDeletedDirSyncGen(canonRoot, canonSub)
				}
			}
			failed, flushErr := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, func(string) error { return errTransient })
			testBeforeRetryDirFailureRecordHook = prevRetryHook
			if !bumped || !errors.Is(flushErr, errTransient) {
				t.Fatalf("expected failure to still be reported when newer gen exists: bumped=%v err=%v", bumped, flushErr)
			}
			if _, ok := failed[canonSub]; !ok {
				t.Fatalf("expected %q in failed map when newer gen is still pending", canonSub)
			}
			curGen, exists := observePendingDeletedDirSyncGen(canonRoot, canonSub)
			if !exists || curGen != bumpedGen {
				t.Fatalf("expected retry-only failure not to mutate newer gen %d, got exists=%v gen=%d", bumpedGen, exists, curGen)
			}
			// Cleanup cleanly.
			if _, err := flushDeletedDirsWithSyncTracking(canonRoot, nil, nil, syncSnapshotDir); err != nil {
				t.Fatalf("cleanup flush: %v", err)
			}
			pendingDeletedDirSyncs.mu.Lock()
			afterOpenFDs := pendingDeletedDirSyncs.openFDs
			pendingDeletedDirSyncs.mu.Unlock()
			if afterOpenFDs != beforeOpenFDs {
				t.Fatalf("expected openFDs=%d after cleanup, got %d", beforeOpenFDs, afterOpenFDs)
			}
		})
	})

	// R16-P2-02: Routine event compaction must preserve the longest unchanged
	// verified prefix across compaction so repeated advance+compact cycles stay
	// O(M) historical block reads (NOT M(M+1)/2), while still authenticating
	// compacted replacement segments, overlapping/tampered segments, revoked
	// legacy StageSnapshotBuild authority, and tampered stage hashes.
	t.Run("r16_p2_02_event_compaction_preserves_longest_unchanged_verified_prefix", func(t *testing.T) {
		const groups = 16
		const totalBlocks = groups * 2
		dir := t.TempDir()
		cache := NewChainFreezerVerificationCache(dir)
		rawMem := rawdb.NewMemoryDatabase()
		countStore := &r16CountingKVStore{KeyValueStore: rawMem}
		db := rawdb.NewChainDB(countStore, nil)
		defer db.Close()

		hashes := make(map[uint64]common.Hash, totalBlocks+2)
		for b := uint64(1); b <= totalBlocks+2; b++ {
			hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, totalBlocks+2, hashes[totalBlocks+2]); err != nil {
			t.Fatal(err)
		}
		chain := &coldBuilderChain{db: db, solidified: totalBlocks + 2, canonicalHashes: hashes}
		runner := NewRunner(chain, Config{Dir: dir, Enabled: true, BuildEventLogs: true})
		addr := common.BytesToAddress(eventLogTestAddress(0xF1))

		buildSingleBlockPair := func(b uint64) (SegmentRef, SegmentRef) {
			t.Helper()
			var txH common.Hash
			binary.BigEndian.PutUint64(txH[24:], b*100)
			rows := []EventLog{{
				BlockNum: b, BlockHash: hashes[b], TxHash: txH, Address: addr,
				Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Data: []byte("r17-p202")},
			}}
			ev, idx := buildV4TestPairForCompactor(t, dir, b, b, hashes[b], rows)
			if err := cache.recordTrustedEventLogs(dir, idx, []SegmentRef{ev}); err != nil {
				t.Fatal(err)
			}
			return ev, idx
		}

		// (a) Alternate advancing 2 small anchored segments and compacting them
		// into 1 settled 2-block segment for `groups` rounds.
		countStore.blockGets.Store(0)
		for g := uint64(0); g < groups; g++ {
			b1, b2 := g*2+1, g*2+2
			for _, b := range []uint64{b1, b2} {
				ev, idx := buildSingleBlockPair(b)
				m, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{ev, idx})
				if err != nil {
					t.Fatalf("Integrate block %d: %v", b, err)
				}
				if err := runner.reconcileEventLogBuildStageWithHint(m, false, b-1); err != nil {
					t.Fatalf("reconcile block %d: %v", b, err)
				}
			}
			compRes, err := CompactEventLogs(dir, EventLogCompactionConfig{
				TargetBlocks:      2,
				MaxSourceSegments: 2,
				NewestFirst:       true,
				VerificationCache: cache,
				DeferRetiredTrim:  false,
			})
			if err != nil || !compRes.Compacted || compRes.FromBlock != b1 || compRes.ToBlock != b2 {
				t.Fatalf("CompactEventLogs group %d [%d,%d]: res=%+v err=%v", g, b1, b2, compRes, err)
			}
		}
		// One final advance after the last compaction to exercise matching all 16 settled groups!
		evTail, idxTail := buildSingleBlockPair(totalBlocks + 1)
		mFinal, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{evTail, idxTail})
		if err != nil {
			t.Fatalf("Integrate tail: %v", err)
		}
		if err := runner.reconcileEventLogBuildStageWithHint(mFinal, false, totalBlocks); err != nil {
			t.Fatalf("reconcile tail: %v", err)
		}
		totalReads := countStore.blockGets.Load()
		if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || row.BlockNum != totalBlocks+1 {
			t.Fatalf("expected StageSnapshotEventLogBuild=%d, got row=%+v ok=%v err=%v", totalBlocks+1, row, ok, err)
		}
		// Linear bound: ~5 reads/group (85 total) vs quadratic M(M+1)/2 + 5*M >= 210+!
		maxLinearReads := int64(groups*6 + 8)
		if totalReads > maxLinearReads {
			t.Fatalf("expected O(M) block reads across %d advance+compact groups (<=%d, NOT quadratic >=%d), got %d",
				groups, maxLinearReads, groups*(groups+1)/2+groups*5, totalReads)
		}

		// (b) Tampered compacted replacement segment OR overlapping historical
		// segment MUST NOT be skipped by the cached anchored set!
		badCompacted := cloneDecodedManifest(mFinal)
		mutated := false
		for i := range badCompacted.Segments {
			if badCompacted.Segments[i].Kind == SegmentEventLog && badCompacted.Segments[i].FromTxNum == 5 && badCompacted.Segments[i].ToTxNum == 6 {
				badCompacted.Segments[i].SourceBlockHash = common.Hash{0xde}.Hex()
				mutated = true
				break
			}
		}
		if !mutated {
			t.Fatal("expected settled compacted segment [5,6] in final manifest")
		}
		authCache := runner.verifiedEventLogAuthCache(db, totalBlocks+1, 0)
		if ok, err := verifyLiveEventSourceHashesFromDBWithCache(db, badCompacted, totalBlocks+1, authCache); err != nil || ok {
			t.Fatalf("expected tampered segment [5,6] to be rejected despite auth cache, got ok=%v err=%v", ok, err)
		}
		// Overlapping rogue segment [3,3] inserted alongside intact [1,2],[3,4]..
		overlapM := cloneDecodedManifest(mFinal)
		overlapM.Segments = append(overlapM.Segments, SegmentRef{
			Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
			FromTxNum: 3, ToTxNum: 3, Path: "log/rogue-overlap-3-3.seg",
			SourceBlockHash: common.Hash{0xbe}.Hex(),
		})
		if ok, err := verifyLiveEventSourceHashesFromDBWithCache(db, overlapM, totalBlocks+1, authCache); err != nil || ok {
			t.Fatalf("expected overlapping rogue segment at block 3 to be rejected despite auth cache, got ok=%v err=%v", ok, err)
		}

		// (c) Revoked legacy StageSnapshotBuild authority MUST still be enforced!
		legacyM := cloneDecodedManifest(mFinal)
		for i := range legacyM.Segments {
			if legacyM.Segments[i].Kind == SegmentEventLog && legacyM.Segments[i].FromTxNum == 1 && legacyM.Segments[i].ToTxNum == 2 {
				legacyM.Segments[i].SourceBlockHash = ""
			}
		}
		runner.recordVerifiedEventLogPrefix(totalBlocks+1, collectEventLogRefsUpTo(legacyM, totalBlocks+1))
		legacyCache := runner.verifiedEventLogAuthCache(db, totalBlocks+1, 0)
		// No StageSnapshotBuild in DB -> legacy verification MUST reject!
		if ok, err := verifyLiveEventSourceHashesFromDBWithCache(db, legacyM, totalBlocks+1, legacyCache); err != nil || ok {
			t.Fatalf("expected revoked legacy authority to be rejected despite auth cache, got ok=%v err=%v", ok, err)
		}

		// (d) Tampered StageSnapshotEventLogBuild hash MUST discard cached anchored set!
		runner.recordVerifiedEventLogPrefix(totalBlocks+1, collectEventLogRefsUpTo(mFinal, totalBlocks+1))
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotEventLogBuild, totalBlocks+1, common.Hash{0xaa}); err != nil {
			t.Fatal(err)
		}
		if tamperedCache := runner.verifiedEventLogAuthCache(db, totalBlocks+1, 0); len(tamperedCache.anchored) != 0 {
			t.Fatalf("expected tampered StageSnapshotEventLogBuild hash to discard cached anchored set, got %d entries", len(tamperedCache.anchored))
		}
	})

	// R16-P2-03: Directory deduplication in checkStagedPublicationRetiredRetention
	// and prepareRetiredMetadataSweepWithFS must use O(1) snapshotFileIdentitySet
	// (NOT O(D^2) linear os.SameFile loops) while still deduplicating aliased dirs.
	t.Run("r16_p2_03_dir_dedup_o1_via_identity_set", func(t *testing.T) {
		const D = 30
		dir := t.TempDir()
		stageRoot := t.TempDir()
		hot, err := rawdb.NewPebbleDB(filepath.Join(stageRoot, "hot"), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer hot.Close()
		stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(stageRoot, "stage"), 16, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.Close()
		chainID := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xF3}).Hex()}
		staging, err := rawdb.NewHistoryStagingManager(hot, stage, rawdb.HistoryStagingIdentity{
			Version: rawdb.HistoryStagingFormatVersion, GenesisHash: common.Hash{0xF3}, NetworkID: 1,
			SourceID: [32]byte{0xF3, 1}, TargetID: [32]byte{0xF3, 2},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
			t.Fatal(err)
		}
		defer historyStagingRetention.Delete(historyStagingRetentionKey(dir))

		cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		if !ok {
			t.Fatal("missing state-domain-change domain config")
		}
		var retiredTrios []SegmentRef
		for i := 0; i < D; i++ {
			epochDir := filepath.Join(dir, fmt.Sprintf("history-staging-epoch-%d", i+1), "history")
			if err := os.MkdirAll(epochDir, 0o755); err != nil {
				t.Fatal(err)
			}
			base := fmt.Sprintf("history-staging-epoch-%d/history/state-domain-change-%d-%d.seg", i+1, i+1, i+1)
			retiredTrios = append(retiredTrios,
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1), Path: base, Size: 8, Checksum: checksumBytes([]byte(fmt.Sprintf("s-%d", i)))},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1), Path: cfg.HistoryIndexPathFor(base), Size: 8, Checksum: checksumBytes([]byte(fmt.Sprintf("i-%d", i)))},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: uint64(i + 1), ToTxNum: uint64(i + 1), Path: cfg.HistoryAccessorPathFor(base), Size: 8, Checksum: checksumBytes([]byte(fmt.Sprintf("k-%d", i)))},
			)
		}
		// Add an external storage tier directory referenced through two distinct
		// lexical paths (`history` -> extHist and `history-staging-epoch-ext/history`
		// -> extHist) so external-tier symlink resolution AND physical dir
		// deduplication are exercised alongside D distinct physical epoch dirs.
		extHist := t.TempDir()
		extCount := 0
		if err := os.Symlink(extHist, filepath.Join(dir, "history")); err == nil {
			extCount = 1
			baseExt1 := fmt.Sprintf("history/state-domain-change-%d-%d.seg", D+1, D+1)
			retiredTrios = append(retiredTrios,
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: D + 1, ToTxNum: D + 1, Path: baseExt1, Size: 8, Checksum: checksumBytes([]byte("s-ext-1"))},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: D + 1, ToTxNum: D + 1, Path: cfg.HistoryIndexPathFor(baseExt1), Size: 8, Checksum: checksumBytes([]byte("i-ext-1"))},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: D + 1, ToTxNum: D + 1, Path: cfg.HistoryAccessorPathFor(baseExt1), Size: 8, Checksum: checksumBytes([]byte("k-ext-1"))},
			)
			if mkErr := os.MkdirAll(filepath.Join(dir, "history-staging-epoch-ext"), 0o755); mkErr == nil {
				if symErr := os.Symlink(extHist, filepath.Join(dir, "history-staging-epoch-ext", "history")); symErr == nil {
					baseExt2 := fmt.Sprintf("history-staging-epoch-ext/history/state-domain-change-%d-%d.seg", D+2, D+2)
					retiredTrios = append(retiredTrios,
						SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: D + 2, ToTxNum: D + 2, Path: baseExt2, Size: 8, Checksum: checksumBytes([]byte("s-ext-2"))},
						SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: D + 2, ToTxNum: D + 2, Path: cfg.HistoryIndexPathFor(baseExt2), Size: 8, Checksum: checksumBytes([]byte("i-ext-2"))},
						SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: D + 2, ToTxNum: D + 2, Path: cfg.HistoryAccessorPathFor(baseExt2), Size: 8, Checksum: checksumBytes([]byte("k-ext-2"))},
					)
				}
			}
		}
		wantSyncedDirs := D + extCount

		// (a) checkStagedPublicationRetiredRetention: O(1) dedup across D dirs + external tier!
		prior := NewManifestForChain(0, 0, nil, chainID)
		prior.Generation = 1
		prior.Retired = retiredTrios
		next := NewManifestForChain(0, 0, nil, chainID)
		next.Generation = 2
		binding := &historyStagingRetentionBinding{manager: staging, ready: true}
		binding.readyAtomic.Store(true)

		var syncedCount atomic.Int32
		prevSync := syncSnapshotOutputDirHook
		syncSnapshotOutputDirHook = func(syncTarget string) error {
			syncedCount.Add(1)
			return syncSnapshotDir(syncTarget)
		}
		beforeAlias := protectedManifestAliasComparisons.Load()
		err = checkStagedPublicationRetiredRetention(dir, prior, next, binding)
		aliasDelta := protectedManifestAliasComparisons.Load() - beforeAlias
		syncSnapshotOutputDirHook = prevSync
		if err != nil {
			t.Fatalf("checkStagedPublicationRetiredRetention across %d dirs: %v", D, err)
		}
		if got := int(syncedCount.Load()); got != wantSyncedDirs {
			t.Fatalf("expected exactly %d physical dir syncs (external tier deduplicated), got %d", wantSyncedDirs, got)
		}
		// Indexed identity set does 0 os.SameFile comparisons for distinct (dev,ino)
		// dirs and 1 per alias hit — vs D*(D-1)/2 = 435 quadratic comparisons!
		if aliasDelta > int64(2*wantSyncedDirs) {
			t.Fatalf("expected O(1) directory dedup comparisons in checkStagedPublicationRetiredRetention (<=%d, NOT %d), got %d", 2*wantSyncedDirs, D*(D-1)/2, aliasDelta)
		}

		// (b) prepareRetiredMetadataSweepWithFS: O(1) dedup across D dirs + external tier!
		if err := PublishManifest(dir, prior); err != nil {
			t.Fatal(err)
		}
		var sweepSynced atomic.Int32
		fs := retiredMetadataOS
		fs.syncDir = func(syncTarget string) error {
			sweepSynced.Add(1)
			return syncSnapshotDir(syncTarget)
		}
		runner := NewRunner(&coldBuilderChain{db: rawdb.NewMemoryChainDB()}, Config{Dir: dir, Enabled: true})
		beforeSweepAlias := protectedManifestAliasComparisons.Load()
		updated, sweep, err := runner.integrateWithRetiredMetadataSweepFS(ctx, NewAggregator(dir), 0, 0, nil, prior, fs)
		sweepAliasDelta := protectedManifestAliasComparisons.Load() - beforeSweepAlias
		if err != nil {
			t.Fatalf("integrateWithRetiredMetadataSweepFS across %d dirs: %v", D, err)
		}
		if sweep.Removed != len(retiredTrios) || len(updated.Retired) != 0 {
			t.Fatalf("expected all %d retired rows removed, got sweep=%+v rem=%d", len(retiredTrios), sweep, len(updated.Retired))
		}
		if got := int(sweepSynced.Load()); got != wantSyncedDirs {
			t.Fatalf("expected exactly %d physical dir syncs in retired_metadata_gc (external tier deduplicated), got %d", wantSyncedDirs, got)
		}
		if sweepAliasDelta > int64(2*wantSyncedDirs) {
			t.Fatalf("expected O(1) directory dedup comparisons in retired_metadata_gc (<=%d, NOT %d), got %d", 2*wantSyncedDirs, D*(D-1)/2, sweepAliasDelta)
		}
	})
}

// TestStorage11_12_Round18_DescendingBacklogCompactionLinearAuth verifies
// R17-P2-01 (#377): starting from a populated backlog of M=16 groups (32
// single-block anchored event segments + indexes), repeatedly invoking
// Runner.tryCompactEventLogs (with its persisted descending
// eventLogCompactMaxToHint) interleaved with frontier advances must perform
// strictly O(M) historical block reads (NOT M(M+1) quadratic reads) in both
// state-coupled and independent-frontier modes, while still authenticating
// compacted replacements, new tails, wider ToTxNum > authBlock refs, tampered
// settled refs, overlapping rogue refs, revoked legacy StageSnapshotBuild, and
// tampered StageSnapshotEventLogBuild hashes.
func TestStorage11_12_Round18_DescendingBacklogCompactionLinearAuth(t *testing.T) {
	ctx := context.Background()
	const groups = 16
	const backlogBlocks = groups * 2
	const finalBlock = backlogBlocks + groups

	for _, independent := range []bool{false, true} {
		mode := "state_coupled"
		if independent {
			mode = "independent_frontier"
		}
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cache := NewChainFreezerVerificationCache(dir)
			rawMem := rawdb.NewMemoryDatabase()
			countStore := &r16CountingKVStore{KeyValueStore: rawMem}
			db := rawdb.NewChainDB(countStore, nil)
			defer db.Close()

			hashes := make(map[uint64]common.Hash, finalBlock+4)
			for b := uint64(1); b <= finalBlock+4; b++ {
				hashes[b] = writeColdBuilderCanonicalBlock(t, db, b)
			}
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, finalBlock+4, hashes[finalBlock+4]); err != nil {
				t.Fatal(err)
			}
			// Leave canonicalHashes == nil so EVERY canonical block lookup hits
			// countStore.blockGets (including stage-hash continuity & Finish checks).
			chain := &coldBuilderChain{db: db, solidified: finalBlock + 4}
			runner := NewRunner(chain, Config{
				Dir:                         dir,
				Enabled:                     true,
				BuildEventLogs:              true,
				EventLogIndependentFrontier: independent,
				CompactEventLogs:            true,
				EventLogCompaction: EventLogCompactionConfig{
					TargetBlocks:      2,
					MaxSourceSegments: 2,
					VerificationCache: cache,
				},
			})
			addr := common.BytesToAddress(eventLogTestAddress(0xF8))

			buildSingleBlockPair := func(b uint64) (SegmentRef, SegmentRef) {
				t.Helper()
				var txH common.Hash
				binary.BigEndian.PutUint64(txH[24:], b*100)
				rows := []EventLog{{
					BlockNum: b, BlockHash: hashes[b], TxHash: txH, Address: addr,
					Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Data: []byte("r18-p201")},
				}}
				ev, idx := buildV4TestPairForCompactor(t, dir, b, b, hashes[b], rows)
				if err := cache.recordTrustedEventLogs(dir, idx, []SegmentRef{ev}); err != nil {
					t.Fatal(err)
				}
				return ev, idx
			}

			// Seed initial backlog [1..backlogBlocks] as single-block anchored pairs
			// and authenticate once at block backlogBlocks.
			initialRefs := make([]SegmentRef, 0, backlogBlocks*2)
			for b := uint64(1); b <= backlogBlocks; b++ {
				ev, idx := buildSingleBlockPair(b)
				initialRefs = append(initialRefs, ev, idx)
			}
			mInit, err := NewAggregator(dir).Integrate(0, 0, initialRefs)
			if err != nil {
				t.Fatalf("Integrate initial backlog: %v", err)
			}
			if err := runner.reconcileEventLogBuildStage(mInit); err != nil {
				t.Fatalf("initial reconcile backlog: %v", err)
			}
			if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || row.BlockNum != backlogBlocks {
				t.Fatalf("initial StageSnapshotEventLogBuild = %+v ok=%v err=%v, want %d", row, ok, err, backlogBlocks)
			}

			// Alternate 1 descending Runner.tryCompactEventLogs call with 1 new
			// frontier block advance across all `groups` backlog pairs!
			countStore.blockGets.Store(0)
			var lastM *Manifest
			for g := uint64(0); g < groups; g++ {
				wantFrom := (groups-1-g)*2 + 1
				wantTo := wantFrom + 1
				evRes, didWork, compErr := runner.tryCompactEventLogs(ctx, false)
				if compErr != nil || !didWork || !evRes.Compacted {
					t.Fatalf("tryCompactEventLogs round %d: didWork=%v res=%+v err=%v", g, didWork, evRes, compErr)
				}
				if evRes.FromBlock != wantFrom || evRes.ToBlock != wantTo {
					t.Fatalf("expected descending compaction round %d to compact [%d,%d], got [%d,%d] (hint=%d)",
						g, wantFrom, wantTo, evRes.FromBlock, evRes.ToBlock, runner.compactionBudget.eventLogCompactMaxToHint)
				}
				bNew := backlogBlocks + g + 1
				ev, idx := buildSingleBlockPair(bNew)
				m, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{ev, idx})
				if err != nil {
					t.Fatalf("Integrate frontier block %d: %v", bNew, err)
				}
				if err := runner.reconcileEventLogBuildStageWithHint(m, false, bNew-1); err != nil {
					t.Fatalf("reconcile frontier block %d: %v", bNew, err)
				}
				lastM = m
			}
			descReads := countStore.blockGets.Load()
			if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || row.BlockNum != finalBlock {
				t.Fatalf("final StageSnapshotEventLogBuild = %+v ok=%v err=%v, want %d", row, ok, err, finalBlock)
			}
			// Per round with canonicalHashes==nil:
			//   - StageSnapshotEventLogBuild continuity check (1 read)
			//   - Compacted replacement terminal check (1 read)
			//   - New frontier block terminal check (1 read)
			//   - Frontier stage boundary hash lookup (1 read)
			//   - Independent-frontier Finish stage verification (1 read)
			// => <= 5-6 reads/round (~80-96 total for 16 groups), vs quadratic
			// M(M+1) = 272 redundant payload terminal checks alone (~350+ total)!
			maxLinearReads := int64(groups*7 + 8)
			if descReads > maxLinearReads {
				t.Fatalf("expected O(M) block reads across %d descending backlog compaction rounds (<=%d, NOT quadratic >=%d), got %d",
					groups, maxLinearReads, groups*(groups+1)+groups*4, descReads)
			}

			// Security check 1: tampered settled ref in middle of manifest -> REJECTED!
			authCache := runner.verifiedEventLogAuthCache(db, finalBlock, 0)
			if len(authCache.anchored) == 0 {
				t.Fatal("expected populated verifiedEventLogAuthCache after descending advances")
			}
			badSettled := cloneDecodedManifest(lastM)
			for i := range badSettled.Segments {
				if badSettled.Segments[i].Kind == SegmentEventLog && badSettled.Segments[i].FromTxNum == 15 && badSettled.Segments[i].ToTxNum == 16 {
					badSettled.Segments[i].SourceBlockHash = common.Hash{0xd1}.Hex()
				}
			}
			if independent {
				pol := eventCanonicalScopePolicy{verify: canonicalEventLogTerminalVerifier(chain, finalBlock+4)}
				if ok, err := verifyManifestEventSourceRefsWithPolicyAndCache(badSettled, 1, finalBlock, pol, authCache); err == nil && ok {
					t.Fatal("independent verifier failed to reject tampered settled segment [15,16]")
				}
			} else {
				if ok, err := verifyLiveEventSourceHashesFromDBWithCache(db, badSettled, finalBlock, authCache); err != nil || ok {
					t.Fatalf("state-coupled verifier failed to reject tampered settled segment [15,16]: ok=%v err=%v", ok, err)
				}
			}

			// Security check 2: overlapping rogue segment -> REJECTED!
			rogueM := cloneDecodedManifest(lastM)
			rogueM.Segments = append(rogueM.Segments, SegmentRef{
				Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
				FromTxNum: 10, ToTxNum: 10, Path: "log/rogue-10-10.seg",
				SourceBlockHash: common.Hash{0xd2}.Hex(),
			})
			if independent {
				pol := eventCanonicalScopePolicy{verify: canonicalEventLogTerminalVerifier(chain, finalBlock+4)}
				if ok, err := verifyManifestEventSourceRefsWithPolicyAndCache(rogueM, 1, finalBlock, pol, authCache); err == nil && ok {
					t.Fatal("independent verifier failed to reject overlapping rogue segment")
				}
			} else {
				if ok, err := verifyLiveEventSourceHashesFromDBWithCache(db, rogueM, finalBlock, authCache); err != nil || ok {
					t.Fatalf("state-coupled verifier failed to reject overlapping rogue segment: ok=%v err=%v", ok, err)
				}
			}

			// Security check 3: wider ref extending past authBlock (ToTxNum > authBlock)
			// MUST NEVER be skipped even if previously passed to recordVerifiedEventLogPrefix!
			widerRef := SegmentRef{
				Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
				FromTxNum: finalBlock, ToTxNum: finalBlock + 2, Path: "log/wider.seg",
				SourceBlockHash: common.Hash{0xd3}.Hex(), // deliberately non-canonical terminal hash!
			}
			runner.recordVerifiedEventLogPrefix(finalBlock, append(collectEventLogRefsUpTo(lastM, finalBlock), widerRef))
			widerCache := runner.verifiedEventLogAuthCache(db, finalBlock, 0)
			if widerCache.canSkipAnchored(widerRef) {
				t.Fatal("wider ref with ToTxNum > authBlock must NEVER be skipped by verifiedEventLogAuthCache")
			}
			widerM := cloneDecodedManifest(lastM)
			widerM.Segments = append(widerM.Segments, widerRef)
			if independent {
				pol := eventCanonicalScopePolicy{verify: canonicalEventLogTerminalVerifier(chain, finalBlock+4)}
				if ok, err := verifyManifestEventSourceRefsWithPolicyAndCache(widerM, 1, finalBlock, pol, widerCache); err == nil && ok {
					t.Fatal("independent verifier failed to reject wider ref with bad terminal hash")
				}
			} else {
				if ok, err := verifyLiveEventSourceHashesFromDBWithCache(db, widerM, finalBlock, widerCache); err != nil || ok {
					t.Fatalf("state-coupled verifier failed to reject wider ref with bad terminal hash: ok=%v err=%v", ok, err)
				}
			}

			// Security check 4: revoked legacy StageSnapshotBuild -> unanchored ref REJECTED!
			legacyM := cloneDecodedManifest(lastM)
			for i := range legacyM.Segments {
				if legacyM.Segments[i].Kind == SegmentEventLog && legacyM.Segments[i].FromTxNum == 1 && legacyM.Segments[i].ToTxNum == 2 {
					legacyM.Segments[i].SourceBlockHash = ""
				}
			}
			runner.recordVerifiedEventLogPrefix(finalBlock, collectEventLogRefsUpTo(legacyM, finalBlock))
			legacyCache := runner.verifiedEventLogAuthCache(db, finalBlock, 0)
			if independent {
				pol := eventCanonicalScopePolicy{
					verify:              canonicalEventLogTerminalVerifier(chain, finalBlock+4),
					legacyStateBoundary: newLazyLegacyEventStateBoundary(chain, finalBlock+4),
				}
				if ok, err := verifyManifestEventSourceRefsWithPolicyAndCache(legacyM, 1, finalBlock, pol, legacyCache); err != nil || ok {
					t.Fatalf("independent verifier failed to reject unanchored ref without StageSnapshotBuild: ok=%v err=%v", ok, err)
				}
			} else {
				if ok, err := verifyLiveEventSourceHashesFromDBWithCache(db, legacyM, finalBlock, legacyCache); err != nil || ok {
					t.Fatalf("state-coupled verifier failed to reject unanchored ref without StageSnapshotBuild: ok=%v err=%v", ok, err)
				}
			}

			// Security check 5: tampered StageSnapshotEventLogBuild hash discards cache!
			runner.recordVerifiedEventLogPrefix(finalBlock, collectEventLogRefsUpTo(lastM, finalBlock))
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotEventLogBuild, finalBlock, common.Hash{0xaa}); err != nil {
				t.Fatal(err)
			}
			if emptyCache := runner.verifiedEventLogAuthCache(db, finalBlock, 0); len(emptyCache.anchored) != 0 {
				t.Fatalf("expected tampered StageSnapshotEventLogBuild hash to discard cache, got %d entries", len(emptyCache.anchored))
			}
		})
	}
}
