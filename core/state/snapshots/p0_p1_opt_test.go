package snapshots

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestCompressedBlockSharedCacheSingleflightAndConcurrency(t *testing.T) {
	dir := t.TempDir()
	recs := randomRecords(42, 4000, 180)
	path, offs := writeCompressedBlockRecords(t, dir, 64, recs)

	shared := newCompressedBlockSharedCache(4 << 20)
	defer shared.close()

	r, err := openCompressedBlockReader(path)
	if err != nil {
		t.Fatalf("openCompressedBlockReader: %v", err)
	}
	r.attachSharedBlockCache(shared)

	const goroutines = 16
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for step := 0; step < 300; step++ {
				idx := (id*17 + step*13) % len(offs)
				rc := offs[idx]
				buf := make([]byte, len(rc.data))
				if _, err := r.ReadAt(buf, int64(rc.off)); err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(buf, rc.data) {
					errCh <- bytes.ErrTooLarge
					return
				}
				tail, err := r.RecordTailAt(rc.off)
				if err != nil {
					errCh <- err
					return
				}
				if len(tail) < len(rc.data) || !bytes.Equal(tail[:len(rc.data)], rc.data) {
					errCh <- bytes.ErrTooLarge
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent shared compressedBlockReader read failed: %v", err)
	}

	hits, misses, usedBytes := shared.stats()
	if hits == 0 || misses == 0 || usedBytes == 0 {
		t.Fatalf("unexpected shared cache stats: hits=%d misses=%d bytes=%d", hits, misses, usedBytes)
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, _, usedAfterClose := shared.stats()
	if usedAfterClose != 0 {
		t.Fatalf("expected shared cache purge after Close, got %d bytes remaining", usedAfterClose)
	}
}

func TestHistoryColdRangeCacheHydratedIsolation(t *testing.T) {
	cache := NewHistoryColdRangeCache()
	gen := cache.ensureEpoch(1, 1)
	owner := common.BytesToAddress([]byte{0x41, 0xaa, 0xbb})
	key := coldRangeCacheKey{
		flat:       rawdb.StateFlatDomainKVLatest,
		owner:      owner,
		generation: 1,
		domain:     kvdomains.ContractStorage,
		key:        "slot-1",
	}
	unhydrated := &rawdb.StateDomainChange{
		TxNum:      50,
		BlockNum:   0, // unhydrated
		FlatDomain: key.flat,
		Owner:      owner,
		Generation: 1,
		Domain:     key.domain,
		Key:        []byte("slot-1"),
		PrevExists: true,
		Prev:       []byte("v1"),
	}
	hydrated := cloneStateDomainChangeForSegment(unhydrated)
	hydrated.BlockNum = 12

	cache.record(gen, key, 10, 10, 100, unhydrated)

	// Non-hydrating caller with hydrateMinTx > hit.TxNum (80 > 50) gets a cache hit.
	if res := cache.lookupForHydrateMinTx(gen, key, 10, 100, 80); !res.resolved || res.hit == nil || res.hit.TxNum != 50 {
		t.Fatalf("expected unhydrated hit for hydrateMinTx=80, got %+v", res)
	}
	// Hydrated-requiring caller (hydrateMinTx=0) MUST miss so it re-hydrates BlockNum/BlockHash.
	if res := cache.lookupForHydrateMinTx(gen, key, 10, 100, 0); res.resolved {
		t.Fatalf("expected miss for hydrateMinTx=0 against unhydrated entry, got %+v", res)
	}
	// Caller with hydrateMinTx <= hit.TxNum (40 <= 50) MUST also miss!
	if res := cache.lookupForHydrateMinTx(gen, key, 10, 100, 40); res.resolved {
		t.Fatalf("expected miss for hydrateMinTx=40 against unhydrated entry at TxNum=50, got %+v", res)
	}

	// Upgrading the cache entry to hydrated serves both hydrated and non-hydrated callers.
	cache.record(gen, key, 10, 10, 100, hydrated)
	if res := cache.lookupForHydrateMinTx(gen, key, 10, 100, 0); !res.resolved || res.hit == nil || res.hit.BlockNum != 12 {
		t.Fatalf("expected hydrated hit with BlockNum=12, got %+v", res)
	}
	// A subsequent unhydrated record must NOT downgrade an already-hydrated entry.
	cache.record(gen, key, 10, 10, 100, unhydrated)
	if res := cache.lookupForHydrateMinTx(gen, key, 10, 100, 0); !res.resolved || res.hit == nil || res.hit.BlockNum != 12 {
		t.Fatalf("unhydrated record downgraded hydrated entry: got %+v", res)
	}
}

func TestColdHydrateMinTxNumContextHelper(t *testing.T) {
	if got := coldHydrateMinTxNum(nil); got != 0 {
		t.Fatalf("nil ctx = %d, want 0", got)
	}
	ctx := WithColdHydrateMinTxNum(context.Background(), 12345)
	if got := coldHydrateMinTxNum(ctx); got != 12345 {
		t.Fatalf("coldHydrateMinTxNum = %d, want 12345", got)
	}
	ctxZero := WithColdHydrateMinTxNum(ctx, 0)
	if got := coldHydrateMinTxNum(ctxZero); got != 12345 {
		t.Fatalf("WithColdHydrateMinTxNum(0) unexpectedly mutated ctx: %d", got)
	}
}

func TestImmutableReadCacheEventLogSegmentReuseAndParallelMultiSegment(t *testing.T) {
	r, baseChain := independentEventFixture(t)
	r.cfg.SyncEventLogTargetBlock = func() (uint64, bool, bool) { return 4, true, false }
	if res, err := r.OnePass(); err != nil || !res.EventLogBuilt {
		t.Fatalf("first event log build = %+v err=%v", res, err)
	}
	if res, err := r.OnePass(); err != nil || !res.EventLogBuilt {
		t.Fatalf("second event log build = %+v err=%v", res, err)
	}

	mgr, err := OpenManager(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetEventLogCanonicalSource(baseChain)
	mgr.SetEventLogTxHashResolver(NewChainDBEventLogTxHashResolver(baseChain.db.(*rawdb.ChainDB)))
	cache := mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())

	// Concurrent multi-segment iteration exercises both parallel segment workers
	// and shared ref-counted EventLogSegment caching under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var got []uint64
			err := mgr.IterateEventLogs(1, 4, EventLogFilter{}, func(row EventLog) (bool, error) {
				got = append(got, row.BlockNum)
				return true, nil
			})
			if err != nil {
				errCh <- err
				return
			}
			if len(got) != 4 || got[0] != 1 || got[1] != 2 || got[2] != 3 || got[3] != 4 {
				errCh <- bytes.ErrTooLarge
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent parallel event-log iteration failed: %v", err)
	}

	cache.mu.Lock()
	cachedEvLogs := len(cache.evLogEntries)
	cache.mu.Unlock()
	if cachedEvLogs < 2 {
		t.Fatalf("expected >= 2 cached EventLogSegments, got %d", cachedEvLogs)
	}

	// Early stop on row 1 must terminate cleanly without leaking goroutines or FDs.
	var count int
	if err := mgr.IterateEventLogs(1, 4, EventLogFilter{}, func(row EventLog) (bool, error) {
		count++
		return false, nil
	}); err != nil {
		t.Fatalf("early-stop IterateEventLogs: %v", err)
	}
	if count != 1 {
		t.Fatalf("early-stop emitted %d rows, want 1", count)
	}

	// EvictPath and Close cleanly retire open EventLogSegment FDs.
	manifest, err := mgr.currentManifest()
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range eventLogRefs(manifest) {
		cache.EvictPath(ref.Path)
	}
	cache.mu.Lock()
	remaining := len(cache.evLogEntries)
	cache.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 cached EventLogSegments after EvictPath, got %d", remaining)
	}
}
