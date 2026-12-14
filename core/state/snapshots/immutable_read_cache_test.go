package snapshots

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestImmutableReadCacheRoutingAndAccessorHitsPreserveTamperDetection(t *testing.T) {
	dir, m, queries := routingFixture(t)
	m = addMetadataRouting(t, dir, m, 1)
	m = addMetadataRouting(t, dir, m, 1)
	m = addMetadataRouting(t, dir, m, 1)
	m = addSmallRoutingFixture(t, dir, m, 3)
	m = addRoutingFixture(t, dir, m, 3)
	m = addAccountRoutingFixture(t, dir, m, 3)

	oracle, err := OpenPinnedManager(dir, m)
	if err != nil {
		t.Fatal(err)
	}
	want, err := oracle.FirstStateDomainChangesContext(context.Background(), 1, 4, queries)
	if err != nil {
		t.Fatal(err)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := mgr.Close(); err != nil {
			t.Fatalf("close manager: %v", err)
		}
	}()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	pinned1, rel1, err := mgr.PinHistoryReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer rel1()

	// Closing a pinned view must never close the parent manager's shared cache.
	if err := pinned1.Close(); err != nil {
		t.Fatalf("pinned close: %v", err)
	}

	got1, err := pinned1.FirstStateDomainChangesContext(context.Background(), 1, 4, queries)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got1, want) {
		t.Fatalf("first cached query mismatch")
	}
	stats1 := cache.Stats()
	if stats1.MetadataEntries < 3 {
		t.Fatalf("expected >= 3 cached metadata routing pages, got %d", stats1.MetadataEntries)
	}
	if stats1.SystemEntries == 0 {
		t.Fatalf("expected cached small/broad system routing entries, got %+v", stats1)
	}
	if stats1.AccountOpenFDs != 1 {
		t.Fatalf("expected 1 open cached account routing FD, got %d", stats1.AccountOpenFDs)
	}
	if stats1.AccessorOpenFDs == 0 {
		t.Fatalf("expected cached .kv accessor readers, got %+v", stats1)
	}
	if stats1.SegmentOpenFDs == 0 {
		t.Fatalf("expected cached .seg history readers, got %+v", stats1)
	}

	// Second independent pinned request must serve metadata, system, account,
	// account pages, and .kv accessors purely from the immutable read cache.
	pinned2, rel2, err := mgr.PinHistoryReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer rel2()
	got2, err := pinned2.FirstStateDomainChangesContext(context.Background(), 1, 4, queries)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got2, want) {
		t.Fatalf("second cached query mismatch")
	}
	stats2 := cache.Stats()
	if stats2.MetadataHits <= stats1.MetadataHits || stats2.MetadataMisses != stats1.MetadataMisses {
		t.Fatalf("metadata routing did not hit cache: before=%+v after=%+v", stats1, stats2)
	}
	if stats2.SystemHits <= stats1.SystemHits || stats2.SystemMisses != stats1.SystemMisses {
		t.Fatalf("system routing did not hit cache: before=%+v after=%+v", stats1, stats2)
	}
	if stats2.AccountHits <= stats1.AccountHits || stats2.AccountMisses != stats1.AccountMisses {
		t.Fatalf("account routing did not hit cache: before=%+v after=%+v", stats1, stats2)
	}
	if stats2.AccountPageHits <= stats1.AccountPageHits || stats2.AccountPageMisses != stats1.AccountPageMisses {
		t.Fatalf("account routing pages did not hit cache: before=%+v after=%+v", stats1, stats2)
	}
	if stats2.AccessorHits <= stats1.AccessorHits || stats2.AccessorMisses != stats1.AccessorMisses {
		t.Fatalf("accessor readers did not hit cache: before=%+v after=%+v", stats1, stats2)
	}
	if stats2.SegmentHits <= stats1.SegmentHits || stats2.SegmentMisses != stats1.SegmentMisses {
		t.Fatalf("history .seg readers did not hit cache: before=%+v after=%+v", stats1, stats2)
	}

	// Tamper with one cached metadata routing page on disk after warm-up:
	// - Cached Manager serves the authenticated immutable in-memory image (0 openat).
	// - Default uncached OpenPinnedManager AND verification still reject the tampered file.
	var metaRef SegmentRef
	for _, ref := range m.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting {
			metaRef = ref
			break
		}
	}
	metaPath := filepath.Join(dir, metaRef.Path)
	original, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Clone(original)
	tampered[len(tampered)-1] ^= 1
	if err := os.WriteFile(metaPath, tampered, 0600); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.WriteFile(metaPath, original, 0600) }()

	absentMeta := queries[7]
	absentMeta.Key = []byte("absent-meta-after-warmup")
	if _, err := pinned2.FirstStateDomainChangesContext(context.Background(), 1, 4, []StateHistoryQuery{absentMeta}); err != nil {
		t.Fatalf("warm immutable read cache unexpectedly re-read tampered metadata page: %v", err)
	}
	if _, err := oracle.FirstStateDomainChangesContext(context.Background(), 1, 4, []StateHistoryQuery{absentMeta}); err == nil {
		t.Fatalf("default uncached OpenPinnedManager accepted tampered metadata routing page")
	}
	if err := checkMetadataHistoryRoutingContext(context.Background(), dir, m, metaRef); err == nil {
		t.Fatalf("checkMetadataHistoryRoutingContext accepted tampered metadata routing page")
	}
}

func TestImmutableReadCacheConcurrentEvictionAndCancellation(t *testing.T) {
	dir, m, queries := accountRoutingFixture(t, 40)
	m = addAccountRoutingFixture(t, dir, m, 3)

	oracle, err := OpenPinnedManager(dir, m)
	if err != nil {
		t.Fatal(err)
	}
	want, err := oracle.FirstStateDomainChangesContext(context.Background(), 1, 3, queries[:12])
	if err != nil {
		t.Fatal(err)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Close() }()

	// Tiny FD cap (1 accessor reader) forces constant LRU eviction while
	// concurrent goroutines hold active borrows under -race.
	cache := mgr.EnableImmutableReadCache(ImmutableReadCacheConfig{
		MetadataRoutingMaxBytes: 1 << 20,
		SystemRoutingMaxBytes:   1 << 20,
		AccountRoutingPageBytes: 64 << 10,
		AccessorMaxReaders:      1,
		AccessorMaxBytes:        4 << 20,
	})

	// Request A opens with a cancellable context, completes, then cancels ctx.
	// Request B must still read cleanly through the same cached reader.
	ctxA, cancelA := context.WithCancel(context.Background())
	gotA, err := mgr.FirstStateDomainChangesContext(ctxA, 1, 3, queries[:6])
	if err != nil {
		t.Fatalf("request A failed: %v", err)
	}
	if !reflect.DeepEqual(gotA, want[:6]) {
		t.Fatalf("request A result mismatch")
	}
	cancelA()

	// Verify canceled context fails immediately without poisoning cache.
	if _, err := mgr.FirstStateDomainChangesContext(ctxA, 1, 3, queries[:6]); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on canceled ctx, got %v", err)
	}
	// Request B with fresh context succeeds cleanly on the cached readers.
	gotB, err := mgr.FirstStateDomainChangesContext(context.Background(), 1, 3, queries[:12])
	if err != nil {
		t.Fatalf("request B failed after request A cancellation: %v", err)
	}
	if !reflect.DeepEqual(gotB, want) {
		t.Fatalf("request B result mismatch")
	}

	// Verify framed header caching still hits through borrowedHistorySegmentReader.
	var accessorRef SegmentRef
	for _, ref := range m.Segments {
		if ref.Kind == SegmentAccessor && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
			accessorRef = ref
			break
		}
	}
	b1, _, sz1, err := cache.acquireAccessorReader(context.Background(), dir, accessorRef)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := cachedHistoryFramedHeader(b1, sz1); err != nil || !ok {
		_ = b1.Close()
		t.Fatalf("expected framed header hit through borrowed reader, ok=%v err=%v", ok, err)
	}
	_ = b1.Close()

	// Concurrent storm under -race with active eviction & re-borrowing.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 15; iter++ {
				pinned, release, err := mgr.PinHistoryReadView()
				if err != nil {
					errCh <- err
					return
				}
				got, err := pinned.FirstStateDomainChangesContext(context.Background(), 1, 3, queries[:12])
				release()
				if err != nil {
					errCh <- err
					return
				}
				if !reflect.DeepEqual(got, want) {
					errCh <- errors.New("concurrent result mismatch")
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent worker error: %v", err)
	}
	if stats := cache.Stats(); stats.AccessorOpenFDs > 1 {
		t.Fatalf("accessor FD cap exceeded: %d > 1", stats.AccessorOpenFDs)
	}
}

func TestImmutableReadCacheManifestPruningAndRetiredEviction(t *testing.T) {
	dir, m, queries := routingFixture(t)
	m = addMetadataRouting(t, dir, m, 1)
	m = addSmallRoutingFixture(t, dir, m, 3)
	m = addAccountRoutingFixture(t, dir, m, 3)

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Close() }()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	if _, err := mgr.FirstStateDomainChangesContext(context.Background(), 1, 4, queries); err != nil {
		t.Fatal(err)
	}
	before := cache.Stats()
	if before.MetadataEntries == 0 || before.SystemEntries == 0 || before.AccountOpenFDs == 0 || before.AccessorOpenFDs == 0 {
		t.Fatalf("cache not populated: %+v", before)
	}

	// Evict a single retired path while a borrow is active: FD must stay usable
	// for the borrower and close as soon as the borrow is released.
	accRef := mustAccountRoutingRef(t, m)
	borrowed, err := cache.acquireAccountRouting(context.Background(), dir, accRef)
	if err != nil {
		t.Fatal(err)
	}
	evictImmutableReadCachesForPath(dir, accRef.Path)
	if afterEvict := cache.Stats(); afterEvict.AccountOpenFDs != 0 {
		_ = borrowed.Close()
		t.Fatalf("expected evicted account routing to leave cache, got %d", afterEvict.AccountOpenFDs)
	}
	// Borrowed handle remains readable until Close.
	lookupKey := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, queries[0].Owner, 0, 0, nil)
	if _, _, _, err := borrowed.lookup(context.Background(), lookupKey); err != nil {
		_ = borrowed.Close()
		t.Fatalf("borrowed account routing failed after eviction while still held: %v", err)
	}
	if err := borrowed.Close(); err != nil {
		t.Fatalf("close retired borrowed account routing: %v", err)
	}

	// Publish a manifest that drops routing refs and verify currentManifest
	// automatically prunes obsolete entries from the cache.
	stripped := cloneManifest(m)
	kept := stripped.Segments[:0]
	for _, ref := range stripped.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting || ref.Kind == SegmentSmallSystemHistoryRouting || ref.Kind == SegmentAccountHistoryRouting {
			continue
		}
		kept = append(kept, ref)
	}
	stripped.Segments = kept
	if err := PublishManifest(dir, stripped); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.currentManifest(); err != nil {
		t.Fatal(err)
	}
	pruned := cache.Stats()
	if pruned.MetadataEntries != 0 || pruned.SystemEntries != 0 || pruned.AccountOpenFDs != 0 {
		t.Fatalf("expected obsolete routing entries pruned on manifest rollover, got %+v", pruned)
	}
	if pruned.AccessorOpenFDs != before.AccessorOpenFDs {
		t.Fatalf("still-active accessor readers should survive manifest rollover: before=%d after=%d", before.AccessorOpenFDs, pruned.AccessorOpenFDs)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("manager close: %v", err)
	}
	if closed := cache.Stats(); closed.AccessorOpenFDs != 0 || closed.MetadataEntries != 0 {
		t.Fatalf("expected all cache entries cleared on Close, got %+v", closed)
	}
}

func TestMetadataHistoryRoutingParallelPrefetchAndReadScope(t *testing.T) {
	dir, m, queries := routingFixture(t)
	m = addMetadataRouting(t, dir, m, 1)
	m = addMetadataRouting(t, dir, m, 1)
	m = addMetadataRouting(t, dir, m, 1)

	var metaRefs []SegmentRef
	for _, ref := range m.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting {
			metaRefs = append(metaRefs, ref)
		}
	}
	if len(metaRefs) != 3 {
		t.Fatalf("expected 3 metadata routing pages, got %d", len(metaRefs))
	}

	// Find the metadata query that exists in the earliest segment (tx 1) so
	// demand-order resolution does not need page 3.
	hitMeta := queries[7]
	if hitMeta.Domain != kvdomains.ContractMetadata {
		t.Fatalf("expected queries[7] to be ContractMetadata, got %v", hitMeta.Domain)
	}
	oracle, err := OpenPinnedManager(dir, m)
	if err != nil {
		t.Fatal(err)
	}
	wantHit, err := oracle.FirstStateDomainChangesContext(context.Background(), 1, 4, []StateHistoryQuery{hitMeta})
	if err != nil {
		t.Fatal(err)
	}
	if wantHit[0] == nil || wantHit[0].TxNum > metaRefs[0].ToTxNum {
		t.Fatalf("expected metadata hit in first page, got %+v (page0=[%d,%d])", wantHit[0], metaRefs[0].FromTxNum, metaRefs[0].ToTxNum)
	}

	// Corrupt page 3 on disk.
	lastPath := filepath.Join(dir, metaRefs[2].Path)
	originalLast, err := os.ReadFile(lastPath)
	if err != nil {
		t.Fatal(err)
	}
	corruptLast := bytes.Clone(originalLast)
	corruptLast[len(corruptLast)-1] ^= 1
	if err := os.WriteFile(lastPath, corruptLast, 0600); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.WriteFile(lastPath, originalLast, 0600) }()

	// Parallel prefetch must suppress page 3's error so hitting page 1 succeeds,
	// while an absent key that reaches page 3 still reports the corruption error.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Close() }()
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	gotHit, err := mgr.FirstStateDomainChangesContext(context.Background(), 1, 4, []StateHistoryQuery{hitMeta})
	if err != nil {
		t.Fatalf("parallel prefetch exposed deferred page-3 error early: %v", err)
	}
	if !reflect.DeepEqual(gotHit, wantHit) {
		t.Fatalf("metadata hit mismatch")
	}
	if stats := cache.Stats(); stats.MetadataEntries != 2 {
		t.Fatalf("expected parallel prefetch to cache the 2 valid pages, got %d", stats.MetadataEntries)
	}

	absentMeta := hitMeta
	absentMeta.Key = []byte("absent-meta-reaches-page3")
	if _, err := mgr.FirstStateDomainChangesContext(context.Background(), 1, 4, []StateHistoryQuery{absentMeta}); err == nil {
		t.Fatalf("expected demand-order error on corrupt page 3 for absent metadata key")
	}

	// Restore page 3 and verify WithHistoryRoutingReadScope reuses metadata pages
	// within a single request on an uncached pinned manager while fresh requests
	// still re-authenticate disk bytes.
	if err := os.WriteFile(lastPath, originalLast, 0600); err != nil {
		t.Fatal(err)
	}
	scopedCtx := WithHistoryRoutingReadScope(context.Background())
	if _, err := oracle.FirstStateDomainChangesContext(scopedCtx, 1, 4, []StateHistoryQuery{absentMeta}); err != nil {
		t.Fatalf("first scoped lookup failed: %v", err)
	}
	if err := os.WriteFile(lastPath, corruptLast, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := oracle.FirstStateDomainChangesContext(scopedCtx, 1, 4, []StateHistoryQuery{absentMeta}); err != nil {
		t.Fatalf("same request scope should reuse authenticated metadata page: %v", err)
	}
	if _, err := oracle.FirstStateDomainChangesContext(WithHistoryRoutingReadScope(context.Background()), 1, 4, []StateHistoryQuery{absentMeta}); err == nil {
		t.Fatalf("fresh request scope accepted tampered metadata page")
	}
}

func TestImmutableReadCacheConfigForHeapLimit(t *testing.T) {
	def := DefaultImmutableReadCacheConfig()
	if got := ImmutableReadCacheConfigForHeapLimit(8 << 30); got != def {
		t.Fatalf("8GiB heap limit should keep full 400MiB default: got=%+v want=%+v", got, def)
	}
	if got := ImmutableReadCacheConfigForHeapLimit(-1); got != def {
		t.Fatalf("unset heap limit should keep full default: got=%+v want=%+v", got, def)
	}
	constrained := ImmutableReadCacheConfigForHeapLimit(2 << 30)
	if constrained.TotalBudgetBytes() >= def.TotalBudgetBytes() || constrained.TotalBudgetBytes() < 64<<20 {
		t.Fatalf("2GiB heap limit should scale budget below default and >= 64MiB: got=%d def=%d", constrained.TotalBudgetBytes(), def.TotalBudgetBytes())
	}
	tiny := ImmutableReadCacheConfigForHeapLimit(256 << 20)
	if tiny.TotalBudgetBytes() < 64<<20 {
		t.Fatalf("tiny heap limit should honor 64MiB floor: got=%d", tiny.TotalBudgetBytes())
	}
}

func TestImmutableReadCacheCompressedAccessorFramedHeaderCacheHit(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	for tx := uint64(1); tx <= 64; tx++ {
		if err := rawdb.WriteStateTxRange(db, tx, common.Hash{byte(tx)}, tx, tx); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChange(db, &rawdb.StateDomainChange{
			BlockNum:   tx,
			BlockHash:  common.Hash{byte(tx)},
			TxNum:      tx,
			Seq:        0,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      common.Address{0x41, byte(tx%7 + 1)},
			PrevExists: true,
			Prev:       bytes.Repeat([]byte{byte(tx)}, 48),
		}); err != nil {
			t.Fatal(err)
		}
	}
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 1, 64, "history/state-domain-change-v11-comp.seg")
	if err != nil {
		t.Fatal(err)
	}

	var accessorRef SegmentRef
	for _, ref := range refs {
		if ref.Kind == SegmentAccessor && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
			path := filepath.Join(dir, ref.Path)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			tmp := path + ".compressed"
			if err := compressBlobToFile(dir, tmp, raw, historyCompressChunkSize); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(tmp, path); err != nil {
				t.Fatal(err)
			}
			ref.Size, ref.Checksum, err = stateDomainChangeBinaryFileMetadata(path)
			if err != nil {
				t.Fatal(err)
			}
			accessorRef = ref
			break
		}
	}
	if accessorRef.Path == "" {
		t.Fatal("missing compressed accessor ref")
	}

	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer func() { _ = cache.Close() }()

	// Request A opens compressed accessor with cancellable context and populates framedHeader cache.
	ctxA, cancelA := context.WithCancel(context.Background())
	bA, _, szA, err := cache.acquireAccessorReader(ctxA, dir, accessorRef)
	if err != nil {
		t.Fatalf("acquire A: %v", err)
	}
	if _, isCompressed := bA.(*borrowedHistorySegmentReader).entry.reader.(*compressedBlockReader); !isCompressed {
		_ = bA.Close()
		t.Fatalf("expected *compressedBlockReader under borrowed reader, got %T", bA.(*borrowedHistorySegmentReader).entry.reader)
	}
	hA, err := decodeStateDomainChangeBinaryAccessorV7Header(contextReaderAt{ctx: ctxA, r: bA}, szA)
	if err != nil {
		_ = bA.Close()
		t.Fatalf("decode V7 header A: %v", err)
	}
	_ = bA.Close()
	cancelA()

	// Request B borrows the same cached compressed accessor with a fresh context.
	// cachedHistoryFramedHeader MUST hit through *borrowedHistorySegmentReader -> *compressedBlockReader
	// -> *historyAccessorPages, and rebound txRuns MUST read cleanly without inheriting A's canceled ctx.
	bB, _, szB, err := cache.acquireAccessorReader(context.Background(), dir, accessorRef)
	if err != nil {
		t.Fatalf("acquire B: %v", err)
	}
	defer func() { _ = bB.Close() }()
	hB, ok, err := cachedHistoryFramedHeader(contextReaderAt{ctx: context.Background(), r: bB}, szB)
	if err != nil || !ok {
		t.Fatalf("expected compressed accessor framed header cache hit, ok=%v err=%v", ok, err)
	}
	if hB.version != hA.version || hB.recordCount != hA.recordCount || hB.keyCount != hA.keyCount {
		t.Fatalf("cached header mismatch: got=%+v want=%+v", hB, hA)
	}
	if hB.txRuns != nil {
		if _, err := hB.txRuns.page(0); err != nil {
			t.Fatalf("rebound txRuns.page(0) failed after request A close/cancel: %v", err)
		}
	}
}

func TestImmutableReadCacheAccountRoutingOpenFDCapCoversMainnetShards(t *testing.T) {
	if immutableAccountRoutingMaxOpenFiles < 256 {
		t.Fatalf("immutableAccountRoutingMaxOpenFiles = %d, want >= 256 to avoid mainnet shard FD churn", immutableAccountRoutingMaxOpenFiles)
	}
	dir, m, _ := routingFixture(t)
	m = addAccountRoutingFixture(t, dir, m, 3)
	var baseRef SegmentRef
	for _, ref := range m.Segments {
		if ref.Kind == SegmentAccountHistoryRouting {
			baseRef = ref
			break
		}
	}
	if baseRef.Path == "" {
		t.Fatal("missing account-history-routing fixture segment")
	}
	raw, err := os.ReadFile(filepath.Join(dir, baseRef.Path))
	if err != nil {
		t.Fatal(err)
	}

	const shardCount = 128
	refs := make([]SegmentRef, shardCount)
	for i := 0; i < shardCount; i++ {
		ref := baseRef
		ref.Path = filepath.Join("routing", "account-routing-shard-"+string(rune('a'+i/26))+string(rune('a'+i%26))+".idx")
		full := filepath.Join(dir, ref.Path)
		if err := os.MkdirAll(filepath.Dir(full), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, raw, 0600); err != nil {
			t.Fatal(err)
		}
		refs[i] = ref
	}

	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer func() { _ = cache.Close() }()

	for _, ref := range refs {
		r, err := cache.acquireAccountRouting(context.Background(), dir, ref)
		if err != nil {
			t.Fatalf("acquireAccountRouting(%s): %v", ref.Path, err)
		}
		if r == nil {
			t.Fatalf("nil account routing lookup for %s", ref.Path)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("close account routing lookup(%s): %v", ref.Path, err)
		}
	}
	before := cache.Stats()
	if before.AccountOpenFDs != shardCount {
		t.Fatalf("AccountOpenFDs = %d, want %d (no eviction churn)", before.AccountOpenFDs, shardCount)
	}
	for _, ref := range refs {
		r, err := cache.acquireAccountRouting(context.Background(), dir, ref)
		if err != nil {
			t.Fatalf("second acquireAccountRouting(%s): %v", ref.Path, err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("second close account routing lookup(%s): %v", ref.Path, err)
		}
	}
	after := cache.Stats()
	if after.AccountMisses != before.AccountMisses {
		t.Fatalf("unexpected account routing cache misses on second pass: before=%d after=%d", before.AccountMisses, after.AccountMisses)
	}
	if after.AccountHits-before.AccountHits != shardCount {
		t.Fatalf("account routing hits delta = %d, want %d", after.AccountHits-before.AccountHits, shardCount)
	}
}
