package blockbuffer

import (
	"bytes"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

const (
	prefetchParallelMinKeys     = 32
	prefetchTargetKeysPerWorker = 32
	prefetchMaxWorkers          = 8
	prefetchMaxPooledValSlab    = 128 << 10
	prefetchMaxPooledBatchCap   = 256
)

var (
	prefetchBatchCounter           = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/batches", nil)
	prefetchParallelBatchesCounter = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/parallel_batches", nil)
	prefetchParallelWorkersCounter = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/parallel_workers", nil)
	prefetchParallelCappedCounter  = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/parallel_capped", nil)
	prefetchBatchDurableCounter    = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/durable_rows", nil)
	prefetchRecheckAttempts        = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/recheck_attempts", nil)
	prefetchRecheckEligible        = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/recheck_eligible", nil)
	prefetchRecheckCachedPresent   = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/recheck_cached_present", nil)
	prefetchRecheckCachedAbsent    = metrics.NewRegisteredCounter("blockbuffer/state_prefetch/recheck_cached_absent", nil)
)

type pendingPrefetch struct {
	index int
	epoch baseReadCacheEpoch
}

type prefetchBatchScratch struct {
	pending   []pendingPrefetch
	batch     []baseReadCachePrefetchItem
	valueSlab []byte
}

var prefetchBatchScratchPool = sync.Pool{
	New: func() any {
		return &prefetchBatchScratch{
			pending: make([]pendingPrefetch, 0, 128),
			batch:   make([]baseReadCachePrefetchItem, 0, 128),
		}
	},
}

func acquirePrefetchBatchScratch(n int) *prefetchBatchScratch {
	s := prefetchBatchScratchPool.Get().(*prefetchBatchScratch)
	if cap(s.pending) < n {
		s.pending = make([]pendingPrefetch, 0, n)
	} else {
		s.pending = s.pending[:0]
	}
	s.batch = s.batch[:0]
	s.valueSlab = s.valueSlab[:0]
	return s
}

func releasePrefetchBatchScratch(s *prefetchBatchScratch) {
	if s == nil {
		return
	}
	if cap(s.pending) > 16384 || cap(s.valueSlab) > prefetchMaxPooledValSlab || cap(s.batch) > prefetchMaxPooledBatchCap {
		return
	}
	clear(s.batch[:cap(s.batch)])
	s.pending = s.pending[:0]
	s.batch = s.batch[:0]
	s.valueSlab = s.valueSlab[:0]
	prefetchBatchScratchPool.Put(s)
}

func flushPrefetchCacheBatch(cache *baseReadCache, s *prefetchBatchScratch) {
	if len(s.batch) > 0 {
		cache.prefetchBatch(s.batch)
		s.batch = s.batch[:0]
		s.valueSlab = s.valueSlab[:0]
	}
}

type prefetchWorkerResult struct {
	index     int
	valOff    uint32
	valLen    uint32
	cachedVal []byte
	readErr   error
	present   bool
	fromCache bool
}

type prefetchWorkerScratch struct {
	results   []prefetchWorkerResult
	batch     []baseReadCachePrefetchItem
	valueSlab []byte
}

var prefetchWorkerScratchPool = sync.Pool{
	New: func() any {
		return &prefetchWorkerScratch{
			results:   make([]prefetchWorkerResult, 0, 64),
			batch:     make([]baseReadCachePrefetchItem, 0, 64),
			valueSlab: make([]byte, 0, 8<<10),
		}
	},
}

func acquirePrefetchWorkerScratch(n int) *prefetchWorkerScratch {
	s := prefetchWorkerScratchPool.Get().(*prefetchWorkerScratch)
	if cap(s.results) < n {
		s.results = make([]prefetchWorkerResult, 0, n)
	} else {
		s.results = s.results[:0]
	}
	s.batch = s.batch[:0]
	s.valueSlab = s.valueSlab[:0]
	return s
}

func releasePrefetchWorkerScratch(s *prefetchWorkerScratch) {
	if s == nil {
		return
	}
	if cap(s.results) > 8192 || cap(s.valueSlab) > prefetchMaxPooledValSlab || cap(s.batch) > prefetchMaxPooledBatchCap {
		return
	}
	clear(s.results[:cap(s.results)])
	clear(s.batch[:cap(s.batch)])
	s.results = s.results[:0]
	s.batch = s.batch[:0]
	s.valueSlab = s.valueSlab[:0]
	prefetchWorkerScratchPool.Put(s)
}

type prefetchWorkerTask struct {
	buffer        *Buffer
	cache         *baseReadCache
	keys          [][]byte
	pending       []pendingPrefetch
	cursor        pointread.Cursor
	scratch       *prefetchWorkerScratch
	version       uint64
	stableVersion bool

	attempts      int64
	eligible      int64
	cachedPresent int64
	cachedAbsent  int64
	durableReads  int64

	wg *sync.WaitGroup
}

func (t *prefetchWorkerTask) execute() {
	scratch := t.scratch
	stableVersion := t.stableVersion
	var (
		copiedStart int
		copiedEnd   int
	)
	viewFn := func(value []byte) error {
		copiedStart = len(scratch.valueSlab)
		scratch.valueSlab = append(scratch.valueSlab, value...)
		copiedEnd = len(scratch.valueSlab)
		return nil
	}
	flushCacheOnly := func() {
		if len(scratch.batch) > 0 {
			t.cache.prefetchBatch(scratch.batch)
			scratch.batch = scratch.batch[:0]
		}
	}

	for _, request := range t.pending {
		key := t.keys[request.index]
		t.attempts++
		if stableVersion && rawdb.IsStatePrefetchKey(key) {
			t.eligible++
			if value, cached := t.buffer.recheckPrefetch(t.cache, key, request.epoch, t.version); cached {
				if value != nil {
					t.cachedPresent++
				} else {
					t.cachedAbsent++
				}
				scratch.results = append(scratch.results, prefetchWorkerResult{
					index:     request.index,
					cachedVal: value,
					present:   value != nil,
					fromCache: true,
				})
				continue
			}
		}
		t.durableReads++
		slabMark := len(scratch.valueSlab)
		copiedStart, copiedEnd = slabMark, slabMark
		present, readErr := t.cursor.View(key, viewFn)
		if readErr != nil || !present {
			scratch.valueSlab = scratch.valueSlab[:slabMark]
			if readErr != nil {
				stableVersion = false
			} else {
				scratch.batch = append(scratch.batch, baseReadCachePrefetchItem{
					key:     key,
					epoch:   request.epoch,
					missing: true,
				})
				if len(scratch.batch) == cap(scratch.batch) {
					flushCacheOnly()
				}
			}
			scratch.results = append(scratch.results, prefetchWorkerResult{
				index:   request.index,
				readErr: readErr,
				present: false,
			})
			continue
		}
		copiedSlice := scratch.valueSlab[copiedStart:copiedEnd:copiedEnd]
		scratch.batch = append(scratch.batch, baseReadCachePrefetchItem{
			key:   key,
			value: copiedSlice,
			epoch: request.epoch,
		})
		if len(scratch.batch) == cap(scratch.batch) {
			flushCacheOnly()
		}
		scratch.results = append(scratch.results, prefetchWorkerResult{
			index:   request.index,
			valOff:  uint32(copiedStart),
			valLen:  uint32(copiedEnd - copiedStart),
			present: true,
		})
	}
	flushCacheOnly()
}

type prefetchCoordinator struct {
	wg      sync.WaitGroup
	bounds  [prefetchMaxWorkers + 1]int
	cursors [prefetchMaxWorkers]pointread.Cursor
	tasks   [prefetchMaxWorkers]prefetchWorkerTask
}

var prefetchCoordinatorPool = sync.Pool{
	New: func() any { return new(prefetchCoordinator) },
}

var (
	prefetchPoolOnce           sync.Once
	prefetchPoolCh             chan *prefetchWorkerTask
	prefetchHelperSem          = make(chan struct{}, prefetchMaxWorkers)
	prefetchOverflowGoroutines atomic.Int64
)

func acquirePrefetchHelpers(wanted int) int {
	acquired := 0
	for acquired < wanted {
		select {
		case prefetchHelperSem <- struct{}{}:
			acquired++
		default:
			return acquired
		}
	}
	return acquired
}

func releasePrefetchHelpers(n int) {
	for range n {
		<-prefetchHelperSem
	}
}

func dispatchPrefetchWorkerTask(task *prefetchWorkerTask) {
	prefetchPoolOnce.Do(func() {
		prefetchPoolCh = make(chan *prefetchWorkerTask, prefetchMaxWorkers*2)
		for range prefetchMaxWorkers {
			go func() {
				for job := range prefetchPoolCh {
					job.execute()
					job.wg.Done()
				}
			}()
		}
	})
	select {
	case prefetchPoolCh <- task:
	default:
		// Defensive fallback only: callers bound in-flight helper tasks via
		// prefetchHelperSem (cap prefetchMaxWorkers) while prefetchPoolCh holds
		// prefetchMaxWorkers*2 items, so steady-state callers never overflow.
		prefetchOverflowGoroutines.Add(1)
		go func() {
			task.execute()
			task.wg.Done()
		}()
	}
}

func desiredPrefetchTargetWorkers(keys [][]byte, pending []pendingPrefetch, maxWorkers int) int {
	n := len(pending)
	if n < prefetchParallelMinKeys || maxWorkers < 2 {
		return 1
	}
	maxW := min(prefetchMaxWorkers, maxWorkers, runtime.GOMAXPROCS(0))
	if maxW < 2 || !hasMultiplePrefetchPrefixRanges(keys, pending) {
		return 1
	}
	return min(maxW, max(2, n/prefetchTargetKeysPerWorker))
}

// partitionPrefetchRanges splits a sorted pending slice of >= prefetchParallelMinKeys
// keys into 2..8 monotonic key-range partitions when the batch spans multiple
// prefix buckets, nudging split points onto owner/prefix boundaries when nearby
// so adjacent workers do not decode the same narrow prefix block twice.
func partitionPrefetchRanges(keys [][]byte, pending []pendingPrefetch, maxWorkers int, bounds *[prefetchMaxWorkers + 1]int) int {
	targetW := desiredPrefetchTargetWorkers(keys, pending, maxWorkers)
	if targetW < 2 {
		return 1
	}
	return partitionPrefetchRangesForTarget(keys, pending, targetW, bounds)
}

func partitionPrefetchRangesForTarget(keys [][]byte, pending []pendingPrefetch, targetW int, bounds *[prefetchMaxWorkers + 1]int) int {
	n := len(pending)
	if targetW < 2 {
		return 1
	}

	bounds[0] = 0
	actualW := 0
	prev := 0
	for w := 1; w < targetW; w++ {
		ideal := (w * n) / targetW
		if ideal <= prev {
			continue
		}
		cut := alignPrefetchPrefixBoundary(keys, pending, ideal, max(prev+4, ideal-6), min(n-4, ideal+6))
		if cut <= prev || cut >= n {
			continue
		}
		actualW++
		bounds[actualW] = cut
		prev = cut
	}
	if prev < n {
		actualW++
		bounds[actualW] = n
	}
	return actualW
}

func hasMultiplePrefetchPrefixRanges(keys [][]byte, pending []pendingPrefetch) bool {
	first := keys[pending[0].index]
	last := keys[pending[len(pending)-1].index]
	pLen := prefetchRoutingPrefixLen(first, last)
	if len(first) < pLen || len(last) < pLen {
		return !bytes.Equal(first, last)
	}
	return !bytes.Equal(first[:pLen], last[:pLen])
}

func prefetchRoutingPrefixLen(first, last []byte) int {
	// Schema-aware SST routing prefixes:
	//  - "kv3-" + top 2 bytes of AccountID20 = 6 bytes
	//  - "state-account-latest-v1-" + top 2 bytes of AccountID20 = 26 bytes
	//  - "state-code-v1-" + top 2 bytes of Hash32 = 16 bytes
	//  - "state-kv-generation-v2-" + top 2 bytes of AccountID20 = 25 bytes
	switch {
	case len(first) >= 24 && bytes.HasPrefix(first, []byte("kv3-")):
		return 6
	case len(first) >= 44 && bytes.HasPrefix(first, []byte("state-account-latest-v1-")):
		return 26
	case len(first) >= 46 && bytes.HasPrefix(first, []byte("state-code-v1-")):
		return 16
	case len(first) >= 43 && bytes.HasPrefix(first, []byte("state-kv-generation-v2-")):
		return 25
	default:
		// Generic keys: find the first differing byte in the sorted extremes;
		// require differences before the very last byte or across >= 2 buckets.
		limit := min(len(first), len(last))
		cpl := 0
		for cpl < limit && first[cpl] == last[cpl] {
			cpl++
		}
		if cpl < limit {
			return cpl + 1
		}
		return limit
	}
}

func alignPrefetchPrefixBoundary(keys [][]byte, pending []pendingPrefetch, ideal, lo, hi int) int {
	if lo >= hi || ideal <= lo || ideal >= hi {
		return ideal
	}
	pLen := min(24, len(keys[pending[ideal].index]))
	if pLen <= 4 {
		return ideal
	}
	// If ideal already sits on an owner/prefix boundary, keep it exact.
	if !hasCommonPrefixLen(keys[pending[ideal-1].index], keys[pending[ideal].index], pLen) {
		return ideal
	}
	for delta := 1; ideal-delta >= lo || ideal+delta <= hi; delta++ {
		if r := ideal + delta; r <= hi && !hasCommonPrefixLen(keys[pending[r-1].index], keys[pending[r].index], pLen) {
			return r
		}
		if l := ideal - delta; l >= lo && !hasCommonPrefixLen(keys[pending[l-1].index], keys[pending[l].index], pLen) {
			return l
		}
	}
	return ideal
}

func hasCommonPrefixLen(a, b []byte, n int) bool {
	if len(a) < n || len(b) < n {
		return false
	}
	return bytes.Equal(a[:n], b[:n])
}

// PrefetchBatch resolves overlays and cache first, then sorts only durable
// misses and reads them with one exact-key cursor (or 2..8 parallel snapshot
// GetCursors when >= 32 misses span multiple prefix ranges, driving concurrent
// NVMe queue depth while invoking visit synchronously on the caller goroutine).
// Capture EVERY invalidation epoch BEFORE opening the snapshot: an epoch sampled
// after a flush could otherwise authorize publishing an older snapshot row into
// the latest cache. Concurrent flushes reject late fills; overlay mutations
// remain authoritative on the subsequent canonical read. No buffer lock is held
// during disk I/O.
func (b *Buffer) PrefetchBatch(keys [][]byte, visit func(int, []byte, bool, error) error) error {
	return b.prefetchBatchWithWorkers(keys, prefetchMaxWorkers, visit)
}

func (b *Buffer) prefetchBatchWithWorkers(keys [][]byte, maxWorkers int, visit func(int, []byte, bool, error) error) (result error) {
	factory, capable := b.base.(pointread.Snapshotter)
	view := b.loadReadView()
	cache := view.baseReadCache
	if !capable || cache == nil {
		for i, key := range keys {
			value, err := b.Prefetch(key)
			present := err == nil
			if b.IsKeyNotFound(err) {
				err = nil
			}
			if err := visit(i, value, present, err); err != nil {
				return err
			}
		}
		return nil
	}
	scratch := acquirePrefetchBatchScratch(len(keys))
	defer releasePrefetchBatchScratch(scratch)
	pending := scratch.pending[:0]
	for i, key := range keys {
		value, found, tomb, classBit, keyHash, hashComputed := lookupLayersNewestWithClass(view.inflight, key, 0, 0, false)
		if !found && !tomb {
			value, found, tomb, _, _, _ = lookupLayersNewestWithClass(view.layers, key, classBit, keyHash, hashComputed)
		}
		if found || tomb {
			if err := visit(i, value, !tomb, nil); err != nil {
				return err
			}
			continue
		}
		value, cached, epoch := cache.getForPrefetchWithEpoch(key)
		if cached {
			if err := visit(i, value, value != nil, nil); err != nil {
				return err
			}
			continue
		}
		pending = append(pending, pendingPrefetch{index: i, epoch: epoch})
	}
	scratch.pending = pending
	if len(pending) == 0 {
		return nil
	}
	slices.SortFunc(pending, func(a, c pendingPrefetch) int { return bytes.Compare(keys[a.index], keys[c.index]) })

	// A flush may expose durable writes before publishing their cache version,
	// and a multi-group flush advances the version only once. Require a
	// quiescent flush boundary before the snapshot and again at any reuse.
	stableVersion := b.flushMu.TryLock()
	var version uint64
	if stableVersion {
		version = cache.version.Load()
		b.flushMu.Unlock()
	}

	coord := prefetchCoordinatorPool.Get().(*prefetchCoordinator)
	defer func() {
		clear(coord.cursors[:])
		clear(coord.tasks[:])
		prefetchCoordinatorPool.Put(coord)
	}()

	workers := 1
	acquiredHelpers := 0
	if targetW := desiredPrefetchTargetWorkers(keys, pending, maxWorkers); targetW >= 2 {
		wantedHelpers := targetW - 1
		acquiredHelpers = acquirePrefetchHelpers(wantedHelpers)
		if acquiredHelpers < wantedHelpers {
			prefetchParallelCappedCounter.Inc(1)
		}
		if acquiredHelpers > 0 {
			defer func() {
				if acquiredHelpers > 0 {
					releasePrefetchHelpers(acquiredHelpers)
				}
			}()
			workers = partitionPrefetchRangesForTarget(keys, pending, 1+acquiredHelpers, &coord.bounds)
			if unused := acquiredHelpers - (workers - 1); unused > 0 {
				releasePrefetchHelpers(unused)
				acquiredHelpers -= unused
			}
		}
	}
	if workers >= 2 {
		return b.prefetchBatchParallel(factory, cache, keys, pending, coord, workers, stableVersion, version, visit)
	}

	snapshot, err := factory.NewPointReadSnapshot()
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, snapshot.Close()) }()
	cursor, err := snapshot.NewCursor(nil)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, cursor.Close()) }()
	prefetchBatchCounter.Inc(1)
	var attempts, eligible, cachedPresent, cachedAbsent int64
	defer func() {
		prefetchRecheckAttempts.Inc(attempts)
		prefetchRecheckEligible.Inc(eligible)
		prefetchRecheckCachedPresent.Inc(cachedPresent)
		prefetchRecheckCachedAbsent.Inc(cachedAbsent)
	}()
	defer flushPrefetchCacheBatch(cache, scratch)

	// Hoist per-row state and the cursor callback outside the loop so durable
	// reads do not allocate a closure + captured error box per requested key.
	var (
		slabMark    int
		copiedValue []byte
	)
	viewFn := func(value []byte) error {
		start := len(scratch.valueSlab)
		scratch.valueSlab = append(scratch.valueSlab, value...)
		copiedValue = scratch.valueSlab[start:len(scratch.valueSlab):len(scratch.valueSlab)]
		return nil
	}

	for _, request := range pending {
		key := keys[request.index]
		attempts++
		if stableVersion && rawdb.IsStatePrefetchKey(key) {
			eligible++
			if value, cached := b.recheckPrefetch(cache, key, request.epoch, version); cached {
				if value != nil {
					cachedPresent++
				} else {
					cachedAbsent++
				}
				if err := visit(request.index, value, value != nil, nil); err != nil {
					return err
				}
				continue
			}
		}
		prefetchBatchDurableCounter.Inc(1)
		slabMark = len(scratch.valueSlab)
		copiedValue = nil
		present, readErr := cursor.View(key, viewFn)
		if readErr != nil || !present {
			scratch.valueSlab = scratch.valueSlab[:slabMark]
			if readErr != nil {
				// A subsequent cursor View can clear its previous positioning
				// error. After a failed View, preserve the original retry path.
				stableVersion = false
			} else {
				scratch.batch = append(scratch.batch, baseReadCachePrefetchItem{
					key:     key,
					epoch:   request.epoch,
					missing: true,
				})
				if len(scratch.batch) == cap(scratch.batch) {
					flushPrefetchCacheBatch(cache, scratch)
				}
			}
			if err := visit(request.index, nil, false, readErr); err != nil {
				return err
			}
			continue
		}
		scratch.batch = append(scratch.batch, baseReadCachePrefetchItem{
			key:   key,
			value: copiedValue,
			epoch: request.epoch,
		})
		if err := visit(request.index, copiedValue, true, nil); err != nil {
			return err
		}
		if len(scratch.batch) == cap(scratch.batch) || len(scratch.valueSlab) >= 64<<10 {
			flushPrefetchCacheBatch(cache, scratch)
		}
	}
	return nil
}

func (b *Buffer) prefetchBatchParallel(
	factory pointread.Snapshotter,
	cache *baseReadCache,
	keys [][]byte,
	pending []pendingPrefetch,
	coord *prefetchCoordinator,
	workers int,
	stableVersion bool,
	version uint64,
	visit func(int, []byte, bool, error) error,
) (result error) {
	var (
		snapshot pointread.Snapshot
		err      error
	)
	if capFactory, ok := b.base.(pointread.CapacitySnapshotter); ok {
		snapshot, err = capFactory.NewPointReadSnapshotWithCapacity(workers)
	} else {
		snapshot, err = factory.NewPointReadSnapshot()
	}
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, snapshot.Close()) }()

	opened := 0
	defer func() {
		for i := 0; i < opened; i++ {
			if coord.cursors[i] != nil {
				result = errors.Join(result, coord.cursors[i].Close())
				coord.cursors[i] = nil
			}
		}
	}()
	for w := 0; w < workers; w++ {
		cursor, cErr := snapshot.NewCursor(nil)
		if cErr != nil {
			return cErr
		}
		coord.cursors[w] = cursor
		opened++
	}

	prefetchBatchCounter.Inc(1)
	prefetchParallelBatchesCounter.Inc(1)
	prefetchParallelWorkersCounter.Inc(int64(workers))

	for w := 0; w < workers; w++ {
		start, end := coord.bounds[w], coord.bounds[w+1]
		coord.tasks[w] = prefetchWorkerTask{
			buffer:        b,
			cache:         cache,
			keys:          keys,
			pending:       pending[start:end],
			cursor:        coord.cursors[w],
			scratch:       acquirePrefetchWorkerScratch(end - start),
			version:       version,
			stableVersion: stableVersion,
			wg:            &coord.wg,
		}
	}
	defer func() {
		for w := 0; w < workers; w++ {
			releasePrefetchWorkerScratch(coord.tasks[w].scratch)
			coord.tasks[w].scratch = nil
		}
	}()

	coord.wg.Add(workers - 1)
	workersWaited := false
	defer func() {
		if !workersWaited {
			coord.wg.Wait()
		}
	}()
	for w := 1; w < workers; w++ {
		dispatchPrefetchWorkerTask(&coord.tasks[w])
	}
	// Execute partition 0 inline on the calling goroutine while helper workers
	// drive concurrent NVMe queue depth on partitions 1..workers-1.
	coord.tasks[0].execute()
	coord.wg.Wait()
	workersWaited = true

	var attempts, eligible, cachedPresent, cachedAbsent, durableReads int64
	for w := 0; w < workers; w++ {
		t := &coord.tasks[w]
		attempts += t.attempts
		eligible += t.eligible
		cachedPresent += t.cachedPresent
		cachedAbsent += t.cachedAbsent
		durableReads += t.durableReads
	}
	prefetchRecheckAttempts.Inc(attempts)
	prefetchRecheckEligible.Inc(eligible)
	prefetchRecheckCachedPresent.Inc(cachedPresent)
	prefetchRecheckCachedAbsent.Inc(cachedAbsent)
	prefetchBatchDurableCounter.Inc(durableReads)

	// Invoke visit synchronously on the caller goroutine so caller closures
	// remain 100% single-threaded and race-free while preserving early stop.
	for w := 0; w < workers; w++ {
		ws := coord.tasks[w].scratch
		slab := ws.valueSlab
		for i := range ws.results {
			res := &ws.results[i]
			var val []byte
			if res.fromCache {
				val = res.cachedVal
			} else if res.present {
				end := res.valOff + res.valLen
				val = slab[res.valOff:end:end]
			}
			if err := visit(res.index, val, res.present, res.readErr); err != nil {
				return err
			}
		}
	}
	return nil
}

// recheckPrefetch may reuse only a row installed at the captured quiescent
// version and before any subsequent flush or key invalidation. Any contention
// falls back to the original cursor. Acquiring flushMu while holding a shard
// is safe only via TryLock: a flusher can hold flushMu while waiting on it.
func (b *Buffer) recheckPrefetch(cache *baseReadCache, key []byte, epoch baseReadCacheEpoch, version uint64) ([]byte, bool) {
	if cache.version.Load() != version {
		return nil, false
	}
	shard := &cache.shards[baseReadCacheShardIndex(key)]
	if !shard.mu.TryRLock() {
		return nil, false
	}
	defer shard.mu.RUnlock()
	entry, ok := shard.entries[string(key)]
	if ok {
		if entry.version != version || cache.invalidations[epoch.slot].Load() != epoch.value || !b.flushMu.TryLock() {
			return nil, false
		}
		defer b.flushMu.Unlock()
		view := b.readView.Load()
		if view == nil || view.baseReadCache != cache || cache.version.Load() != version ||
			cache.invalidations[epoch.slot].Load() != epoch.value {
			return nil, false
		}
		entry.reference(baseReadCacheReferencePrefetch)
		value := entry.value
		if value != nil {
			entry.exposed.Store(true)
		}
		return value, true
	}
	if cache.invalidations[epoch.slot].Load() != epoch.value ||
		!shard.lookupNegExactVersionForRecheckRLocked(key, version) ||
		!b.flushMu.TryLock() {
		return nil, false
	}
	defer b.flushMu.Unlock()
	view := b.readView.Load()
	if view == nil || view.baseReadCache != cache || cache.version.Load() != version ||
		cache.invalidations[epoch.slot].Load() != epoch.value {
		return nil, false
	}
	return nil, true
}

// DurableBaseReader exposes the underlying durable store so read-only sidecars
// (such as .cidx CodeSizeIndex and .sflt EmptySloadTracker) can resolve the
// backing store identity without bypassing Buffer's unsolidified overlays.
func (b *Buffer) DurableBaseReader() ethdb.KeyValueReader {
	if b == nil {
		return nil
	}
	return b.base
}

// ProbeStateKVLatestMemory checks whether a structured flat-latest key is
// present or tombstoned in any unsolidified Buffer layer or resident in
// baseReadCache without issuing a Pebble read. When b sits atop another
// *Buffer (e.g. BuildBlock's ephemeral buffer over bc.buffer, or rewind state
// walks), it probes every nested *Buffer ancestor as well.
func (b *Buffer) ProbeStateKVLatestMemory(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey []byte) (resolved bool, valid bool) {
	if b == nil {
		return false, false
	}
	total := len(prefix) + common.AccountIDLength + 10 + len(logicalKey)
	var stack [splitReadKeyStackSize]byte
	var key []byte
	if total <= len(stack) {
		key = appendStateKVLatestKey(stack[:0], prefix, accountID, generation, domain, logicalKey)
	} else {
		key = appendStateKVLatestKey(make([]byte, 0, total), prefix, accountID, generation, domain, logicalKey)
	}
	var classBit uint32
	var keyHash uint64
	var hashComputed bool
	for cur := b; cur != nil; {
		view := cur.loadReadView()
		var found, tomb bool
		if _, found, tomb, classBit, keyHash, hashComputed = lookupLayersNewestWithClass(view.inflight, key, classBit, keyHash, hashComputed); found || tomb {
			return true, true
		}
		if _, found, tomb, classBit, keyHash, hashComputed = lookupLayersNewestWithClass(view.layers, key, classBit, keyHash, hashComputed); found || tomb {
			return true, true
		}
		if cache := view.baseReadCache; cache != nil {
			if _, ok, _ := cache.getWithEpochMode(key, false); ok {
				return true, true
			}
		}
		parent, ok := cur.base.(*Buffer)
		if !ok {
			break
		}
		cur = parent
	}
	return false, true
}

// DurableBaseReader exposes StorageReadScope's backing Buffer base reader so
// sidecar validators can verify the full reader chain down to durable storage.
func (s *StorageReadScope) DurableBaseReader() ethdb.KeyValueReader {
	if s == nil || s.buffer == nil {
		return nil
	}
	return s.buffer.base
}

// ProbeStateKVLatestMemory checks whether a structured flat-latest key is
// resolved by StorageReadScope's pinned overlay topology or snapshot-versioned
// baseReadCache (and any nested parent *Buffer) without touching the underlying
// Pebble GetCursor.
func (s *StorageReadScope) ProbeStateKVLatestMemory(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey []byte) (resolved bool, valid bool) {
	if s == nil || s.snapshot == nil || s.cursor == nil || s.buffer == nil {
		return false, false
	}
	current := s.buffer.loadReadView().inflight
	if len(current) == 0 || current[len(current)-1] != s.active {
		return false, false
	}
	total := len(prefix) + common.AccountIDLength + 10 + len(logicalKey)
	var stack [splitReadKeyStackSize]byte
	var key []byte
	if total <= len(stack) {
		key = appendStateKVLatestKey(stack[:0], prefix, accountID, generation, domain, logicalKey)
	} else {
		key = appendStateKVLatestKey(make([]byte, 0, total), prefix, accountID, generation, domain, logicalKey)
	}
	view := s.snapshot.view
	_, found, deleted, classBit, keyHash, hashComputed := lookupLayersNewestWithClass(view.inflight, key, 0, 0, false)
	if found || deleted {
		return true, true
	}
	if _, found, deleted, _, _, _ = lookupLayersNewestWithClass(view.layers, key, classBit, keyHash, hashComputed); found || deleted {
		return true, true
	}
	if cache := view.baseReadCache; cache != nil {
		if cached, _, _, _ := cache.probeAtVersionForPrefetch(key, s.snapshot.cacheVersion); cached {
			return true, true
		}
	}
	if parent, ok := s.buffer.base.(*Buffer); ok && parent != nil {
		return parent.ProbeStateKVLatestMemory(prefix, accountID, generation, domain, logicalKey)
	}
	return false, true
}
