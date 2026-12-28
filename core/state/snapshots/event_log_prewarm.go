package snapshots

import (
	"context"
	"errors"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultEventLogPrewarmBytesPerSec caps background post-startup SHA-256
	// content authentication throughput for cold event-log companions so a
	// single sequential QD=1 worker warms the in-memory verification set
	// without competing with live sync or RPC traffic.
	DefaultEventLogPrewarmBytesPerSec int64 = 256 << 20

	// DefaultEventLogBackfillWorkers caps Phase-2 background full semantic
	// verification workers for active event-log companion sets missing from
	// the persistent verification cache (e.g. offline-upgraded V8 segments).
	DefaultEventLogBackfillWorkers = 2

	eventLogBackfillPersistBatchSegments = 16
	maxEventLogPrewarmWarnLogs           = 5
)

var (
	eventLogPrewarmBytesPerSec            atomic.Int64
	eventLogBackfillWorkers               atomic.Int32
	testBeforeEventLogBackfillSegmentHook func(ref SegmentRef)
)

func init() {
	eventLogPrewarmBytesPerSec.Store(DefaultEventLogPrewarmBytesPerSec)
	eventLogBackfillWorkers.Store(DefaultEventLogBackfillWorkers)
}

// StartEventLogVerificationPrewarm starts background verification warming for
// active cold event-log companion sets from newest to oldest:
//   - Phase 1: a single sequential QD=1 worker pre-authenticates persistent
//     event-log-index companion proofs via SHA-256 into the in-memory cache.
//   - Phase 2: bounded low-priority workers (default 2) backfill any remaining
//     active companion sets absent from both memory and the persistent cache
//     via full semantic verification (verifyEventLogIndexContextWithOpts),
//     periodically persisting newly proven entries so cold eth_getLogs RPCs
//     never stall on synchronous verification after offline upgrades.
//
// The returned stop function cancels and waits for all workers to exit. Calling
// Manager.Close also stops and joins the workers cleanly.
func (m *Manager) StartEventLogVerificationPrewarm(ctx context.Context) func() {
	if m == nil || m.pinned || m.chainVerificationCache == nil {
		return func() {}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return func() {}
	}
	indexRefs := eventLogIndexRefs(manifest)
	if len(indexRefs) == 0 {
		return func() {}
	}
	// Warm newest (hottest) block ranges first so recent historical eth_getLogs
	// traffic hits memory immediately after restart.
	indexRefs = append([]SegmentRef(nil), indexRefs...)
	sort.Slice(indexRefs, func(i, j int) bool {
		if indexRefs[i].ToTxNum != indexRefs[j].ToTxNum {
			return indexRefs[i].ToTxNum > indexRefs[j].ToTxNum
		}
		if indexRefs[i].FromTxNum != indexRefs[j].FromTxNum {
			return indexRefs[i].FromTxNum > indexRefs[j].FromTxNum
		}
		return indexRefs[i].Path < indexRefs[j].Path
	})
	evRefs := eventLogRefs(manifest)

	m.prewarmMu.Lock()
	for {
		if m.prewarmClosed {
			m.prewarmMu.Unlock()
			return func() {}
		}
		if m.prewarmDone == nil {
			break
		}
		prevCancel := m.prewarmCancel
		prevDone := m.prewarmDone
		m.prewarmMu.Unlock()
		if prevCancel != nil {
			prevCancel()
		}
		<-prevDone
		m.prewarmMu.Lock()
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	m.prewarmCancel = cancel
	m.prewarmDone = done
	m.prewarmMu.Unlock()

	go func() {
		defer func() {
			cancel()
			m.prewarmMu.Lock()
			if m.prewarmDone == done {
				m.prewarmCancel = nil
				m.prewarmDone = nil
			}
			m.prewarmMu.Unlock()
			close(done)
		}()

		started := time.Now()
		activeManifest := manifest
		activeIndexByPath := make(map[string]SegmentRef, len(indexRefs))
		for _, ref := range indexRefs {
			activeIndexByPath[ref.Path] = ref
		}

		// Phase 1: fast SHA-256 prewarm for entries already in eventPersistent.
		var (
			verifiedCount int
			skippedCount  int
			errCount      int
			warnedCount   int
			totalBytes    uint64
		)
		for _, indexRef := range indexRefs {
			if err := m.yieldForForeground(runCtx); err != nil {
				return
			}
			curManifest, mErr := m.currentManifest()
			if mErr != nil || curManifest == nil {
				return
			}
			if curManifest != activeManifest {
				activeManifest = curManifest
				evRefs = eventLogRefs(curManifest)
				curIndexes := eventLogIndexRefs(curManifest)
				activeIndexByPath = make(map[string]SegmentRef, len(curIndexes))
				for _, ref := range curIndexes {
					activeIndexByPath[ref.Path] = ref
				}
			}
			curRef, stillActive := activeIndexByPath[indexRef.Path]
			if !stillActive || curRef != indexRef {
				skippedCount++
				continue
			}
			companions := eventLogRefsForIndex(evRefs, indexRef)
			if !eventLogRangeCoveredByRefs(companions, indexRef.FromTxNum, indexRef.ToTxNum) {
				skippedCount++
				continue
			}
			segStart := time.Now()
			bytesHashed, verified, vErr := m.chainVerificationCache.prewarmEventLogIndexContext(runCtx, m.dir, indexRef, companions)
			if runCtx.Err() != nil {
				return
			}
			totalBytes += bytesHashed
			if vErr != nil {
				if errors.Is(vErr, os.ErrNotExist) {
					skippedCount++
				} else {
					errCount++
					if warnedCount < maxEventLogPrewarmWarnLogs {
						warnedCount++
						coldSnapshotLog.Warn("Event-log verification prewarm failed for segment",
							"path", indexRef.Path, "from", indexRef.FromTxNum, "to", indexRef.ToTxNum, "err", vErr)
					}
				}
			} else if verified {
				verifiedCount++
			} else {
				skippedCount++
			}
			// Pace each hashed segment independently so slow storage periods
			// never accumulate credit for unrestricted catch-up I/O bursts.
			if rate := eventLogPrewarmBytesPerSec.Load(); rate > 0 && bytesHashed > 0 {
				wantElapsed := time.Duration(float64(bytesHashed) / float64(rate) * float64(time.Second))
				if sleep := wantElapsed - time.Since(segStart); sleep > 0 {
					timer := time.NewTimer(sleep)
					select {
					case <-runCtx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
			}
		}
		if runCtx.Err() != nil {
			return
		}
		m.chainVerificationCache.persistPendingAdvisory()
		if verifiedCount > 0 || errCount > 0 {
			coldSnapshotLog.Info("Event-log verification prewarm complete",
				"total", len(indexRefs),
				"verified", verifiedCount,
				"skipped", skippedCount,
				"errors", errCount,
				"bytes", totalBytes,
				"elapsed", time.Since(started).Round(time.Millisecond))
		}

		// Phase 2: background semantic verification backfill for active
		// event-log companion sets not yet in memory or persistent cache.
		m.runEventLogVerificationBackfill(runCtx)
	}()

	var stopOnce sync.Once
	return func() {
		stopOnce.Do(func() {
			cancel()
			<-done
		})
	}
}

func (m *Manager) runEventLogVerificationBackfill(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	curManifest, mErr := m.currentManifest()
	if mErr != nil || curManifest == nil {
		return
	}
	curIndexes := eventLogIndexRefs(curManifest)
	if len(curIndexes) == 0 {
		return
	}
	sortedIndexes := append([]SegmentRef(nil), curIndexes...)
	sort.Slice(sortedIndexes, func(i, j int) bool {
		if sortedIndexes[i].ToTxNum != sortedIndexes[j].ToTxNum {
			return sortedIndexes[i].ToTxNum > sortedIndexes[j].ToTxNum
		}
		if sortedIndexes[i].FromTxNum != sortedIndexes[j].FromTxNum {
			return sortedIndexes[i].FromTxNum > sortedIndexes[j].FromTxNum
		}
		return sortedIndexes[i].Path < sortedIndexes[j].Path
	})
	curEvRefs := eventLogRefs(curManifest)

	backfillRefs := make([]SegmentRef, 0, len(sortedIndexes))
	for _, indexRef := range sortedIndexes {
		if ctx.Err() != nil {
			return
		}
		companions := eventLogRefsForIndex(curEvRefs, indexRef)
		if !eventLogRangeCoveredByRefs(companions, indexRef.FromTxNum, indexRef.ToTxNum) {
			continue
		}
		if m.chainVerificationCache.needsEventLogBackfill(m.dir, indexRef, companions) {
			backfillRefs = append(backfillRefs, indexRef)
		}
	}
	if len(backfillRefs) == 0 {
		return
	}

	phase2Started := time.Now()
	workers := int(eventLogBackfillWorkers.Load())
	if workers <= 0 {
		workers = DefaultEventLogBackfillWorkers
	}
	if workers > len(backfillRefs) {
		workers = len(backfillRefs)
	}

	var (
		manifestMu        sync.Mutex
		cachedManifest    = curManifest
		cachedEvRefs      = curEvRefs
		cachedIndexByPath = make(map[string]SegmentRef, len(curIndexes))
	)
	for _, ref := range curIndexes {
		cachedIndexByPath[ref.Path] = ref
	}
	lookupActiveCompanions := func(indexRef SegmentRef) ([]SegmentRef, bool) {
		liveManifest, err := m.currentManifest()
		if err != nil || liveManifest == nil {
			return nil, false
		}
		manifestMu.Lock()
		if liveManifest != cachedManifest {
			cachedManifest = liveManifest
			cachedEvRefs = eventLogRefs(liveManifest)
			liveIndexes := eventLogIndexRefs(liveManifest)
			cachedIndexByPath = make(map[string]SegmentRef, len(liveIndexes))
			for _, ref := range liveIndexes {
				cachedIndexByPath[ref.Path] = ref
			}
		}
		curRef, stillActive := cachedIndexByPath[indexRef.Path]
		evSnapshot := cachedEvRefs
		manifestMu.Unlock()
		if !stillActive || curRef != indexRef {
			return nil, false
		}
		companions := eventLogRefsForIndex(evSnapshot, indexRef)
		if !eventLogRangeCoveredByRefs(companions, indexRef.FromTxNum, indexRef.ToTxNum) {
			return nil, false
		}
		return companions, true
	}

	var (
		nextIdx          atomic.Int64
		backfillVerified atomic.Int64
		backfillSkipped  atomic.Int64
		backfillErrors   atomic.Int64
		backfillWarned   atomic.Int64
		wg               sync.WaitGroup
	)
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if err := m.yieldForForeground(ctx); err != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(backfillRefs) {
					return
				}
				indexRef := backfillRefs[idx]
				if hook := testBeforeEventLogBackfillSegmentHook; hook != nil {
					hook(indexRef)
				}
				if ctx.Err() != nil {
					return
				}
				companions, active := lookupActiveCompanions(indexRef)
				if !active {
					backfillSkipped.Add(1)
					continue
				}
				if !m.chainVerificationCache.needsEventLogBackfill(m.dir, indexRef, companions) {
					backfillSkipped.Add(1)
					continue
				}
				_, route, admitted, vErr := m.chainVerificationCache.verifyEventLogIndexContextInternal(
					ctx,
					m.dir,
					indexRef,
					companions,
					true,
					func() bool {
						curCompanions, stillActive := lookupActiveCompanions(indexRef)
						return stillActive && sameEventLogCompanionRefs(companions, curCompanions)
					},
				)
				if ctx.Err() != nil {
					return
				}
				if vErr != nil {
					if errors.Is(vErr, os.ErrNotExist) {
						backfillSkipped.Add(1)
					} else {
						backfillErrors.Add(1)
						if backfillWarned.Add(1) <= maxEventLogPrewarmWarnLogs {
							coldSnapshotLog.Warn("Event-log verification backfill failed for segment",
								"path", indexRef.Path, "from", indexRef.FromTxNum, "to", indexRef.ToTxNum, "err", vErr)
						}
					}
					continue
				}
				if admitted && route == chainFreezerVerificationFull {
					if n := backfillVerified.Add(1); n%eventLogBackfillPersistBatchSegments == 0 {
						m.chainVerificationCache.persistPendingAdvisory()
					}
				} else {
					backfillSkipped.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	if ctx.Err() != nil {
		return
	}
	m.chainVerificationCache.flushPendingAdvisory()
	if verified := backfillVerified.Load(); verified > 0 || backfillErrors.Load() > 0 {
		coldSnapshotLog.Info("Event-log verification backfill complete",
			"total", len(backfillRefs),
			"verified", verified,
			"skipped", backfillSkipped.Load(),
			"errors", backfillErrors.Load(),
			"elapsed", time.Since(phase2Started).Round(time.Millisecond))
	}
}

// BeginStopEventLogVerificationPrewarm signals the background prewarm worker
// to cancel without blocking so latency-sensitive shutdown steps (such as
// stopping block production and network ingress) are never delayed by storage
// stalls. Call the stop function returned by StartEventLogVerificationPrewarm
// or Manager.Close to wait for the worker to exit.
func (m *Manager) BeginStopEventLogVerificationPrewarm() {
	if m == nil {
		return
	}
	m.prewarmMu.Lock()
	cancel := m.prewarmCancel
	m.prewarmMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (m *Manager) stopEventLogVerificationPrewarm(markClosed bool) {
	if m == nil {
		return
	}
	m.prewarmMu.Lock()
	if markClosed {
		m.prewarmClosed = true
	}
	cancel := m.prewarmCancel
	done := m.prewarmDone
	m.prewarmMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}
