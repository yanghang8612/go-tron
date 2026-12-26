package pruning

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

const (
	historyChunkGCMetaRows = 64
	historyChunkGCBuckets  = 4
)

// HistorySharedChunkGCStats records this pass's committed metadata retirements,
// not bytes reclaimed by compaction. Deferred buckets remain in the circular
// metadata sweep. Errors retain the previous cursor and do not undo or block
// the normal already-authorized hot-history prune.
type HistorySharedChunkGCStats struct {
	Scanned, Candidates, Retired, NonEmpty, NotCovered, Busy, Errors uint64
	ProbeAttempts, ProbeBusy                                         uint64
	LastError                                                        string
	// Queued admission is a subset of the ordinary bucket outcomes. Errors
	// include work failures after admission, so they can overlap Admitted.
	// Work duration covers only the synchronous retirement callback, not lock
	// wait, canonical proof, compaction, or total CPU time.
	QueuedAttempts, QueuedAdmitted, QueuedBusy, QueuedErrors uint64
	QueuedWorkNanos, QueuedWorkMaxNanos                      uint64
}

type historyChunkGCState struct {
	mu        sync.Mutex
	statsMu   sync.Mutex
	cursor    []byte
	lastError time.Time
	total     HistorySharedChunkGCStats
}

func (s *historyChunkGCState) stats() HistorySharedChunkGCStats {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	return s.total
}

func newHistoryChunkGCMetrics(namespace string) map[string]*metrics.Gauge {
	prefix := namespace + "shared/gc/"
	if namespace == defaultPrunerMetricsNamespace {
		prefix = "state/history/shared/gc/"
	}
	out := make(map[string]*metrics.Gauge)
	for _, name := range []string{"enabled", "scanned_meta", "candidates", "retired", "nonempty", "deferred_coverage", "deferred_busy", "probe_attempts", "probe_busy", "errors", "queued_attempts", "queued_admitted", "queued_busy", "queued_errors", "queued_work_total_ns", "queued_work_max_ns"} {
		out[name] = metrics.GetOrRegisterGauge(prefix+name, nil)
	}
	return out
}

func updateHistoryChunkGCMetrics(gauges map[string]*metrics.Gauge, enabled bool, stats HistorySharedChunkGCStats) {
	values := map[string]uint64{"scanned_meta": stats.Scanned, "candidates": stats.Candidates, "retired": stats.Retired, "nonempty": stats.NonEmpty, "deferred_coverage": stats.NotCovered, "deferred_busy": stats.Busy, "errors": stats.Errors}
	values["queued_attempts"], values["queued_admitted"] = stats.QueuedAttempts, stats.QueuedAdmitted
	values["probe_attempts"], values["probe_busy"] = stats.ProbeAttempts, stats.ProbeBusy
	values["queued_busy"], values["queued_errors"] = stats.QueuedBusy, stats.QueuedErrors
	values["queued_work_total_ns"], values["queued_work_max_ns"] = stats.QueuedWorkNanos, stats.QueuedWorkMaxNanos
	if enabled {
		values["enabled"] = 1
	} else {
		values["enabled"] = 0
	}
	for name, value := range values {
		if gauge := gauges[name]; gauge != nil {
			gauge.Update(prunerUintGauge(value))
		}
	}
}

func (w Worker) pruneHistorySharedChunks(ctx context.Context, coverage *snapshotStateDomainCoverageGate, head uint64) (stats HistorySharedChunkGCStats) {
	state := w.historyChunkGC
	if state == nil {
		state = &historyChunkGCState{}
	}
	// Only this bounded optional phase is serialized. Its private sweep mutex
	// has no chain/index/maintenance-lease reverse dependency. The caller holds
	// no maintenance lease; the same inline lifecycle that pins coverage for
	// hot pruning remains alive throughout any queued guard handoff.
	state.mu.Lock()
	defer state.mu.Unlock()
	defer func() {
		state.statsMu.Lock()
		defer state.statsMu.Unlock()
		state.total.Scanned += stats.Scanned
		state.total.Candidates += stats.Candidates
		state.total.Retired += stats.Retired
		state.total.NonEmpty += stats.NonEmpty
		state.total.NotCovered += stats.NotCovered
		state.total.Busy += stats.Busy
		state.total.ProbeAttempts += stats.ProbeAttempts
		state.total.ProbeBusy += stats.ProbeBusy
		state.total.Errors += stats.Errors
		state.total.QueuedAttempts += stats.QueuedAttempts
		state.total.QueuedAdmitted += stats.QueuedAdmitted
		state.total.QueuedBusy += stats.QueuedBusy
		state.total.QueuedErrors += stats.QueuedErrors
		state.total.QueuedWorkNanos += stats.QueuedWorkNanos
		state.total.QueuedWorkMaxNanos = max(state.total.QueuedWorkMaxNanos, stats.QueuedWorkMaxNanos)
		if stats.LastError != "" {
			state.total.LastError = stats.LastError
		}
	}()
	reportError := func(err error) {
		stats.Errors++
		stats.LastError = err.Error()
		if ctx.Err() == nil && time.Since(state.lastError) >= time.Minute {
			log.Warn("History shared chunk GC deferred after error", "err", err)
			state.lastError = time.Now()
		}
	}
	if coverage == nil || len(coverage.segments) == 0 {
		return stats
	}
	page, err := rawdb.ScanStateHistoryChunkGCBuckets(ctx, w.DB, state.cursor, head, historyChunkGCMetaRows, historyChunkGCBuckets)
	if err != nil {
		reportError(err)
		return stats
	}
	stats.Scanned, stats.Candidates = page.Scanned, uint64(len(page.Buckets))
	guardAttempted := false
	for _, bucket := range page.Buckets {
		first, last, err := rawdb.StateHistoryChunkBucketBounds(bucket)
		if err != nil {
			reportError(err)
			return stats
		}
		// The first covered bucket gets a full guard attempt even without
		// queued admission. For later candidates, a busy nonblocking lock
		// probe avoids reading 1,024
		// tx ranges and authenticating old cold files for an attempt that
		// cannot currently enter the writer guard. A ready probe is only a
		// hint: coverage and the real guard still run afterward, and any
		// change between them is handled by that final guard.
		if guardAttempted && w.HistoryRangeGuardProbe != nil {
			stats.ProbeAttempts++
			ready, err := w.HistoryRangeGuardProbe(ctx)
			if err != nil {
				reportError(err)
				return stats
			}
			if !ready {
				stats.ProbeBusy++
				continue
			}
		}
		covered, err := w.historyChunkBucketCovered(ctx, coverage, head, first, last)
		if err != nil {
			reportError(err)
			return stats
		}
		if !covered {
			stats.NotCovered++
			continue
		}
		var result rawdb.StateHistoryChunkRetirement
		guard := w.HistoryRangeGuard
		// Give at most one completely covered bucket a fair chain-lock
		// handoff per pass. Consume admission before calling the guard, even
		// when its index TryLock is busy or a proof fails. All remaining
		// candidates retain the opportunistic path. The existing queue
		// configuration controls this capability; no new lock protocol is
		// introduced. This is a count bound, not a wall-clock I/O timeout:
		// the guard checks cancellation as soon as its mutex handoff completes.
		queued := w.HistoryRangeQueuedGuard != nil && stats.QueuedAttempts == 0
		if queued {
			guard = w.HistoryRangeQueuedGuard
			stats.QueuedAttempts++
		}
		guardAttempted = true
		admitted, err := guard(ctx, last, func() error {
			if queued {
				started := time.Now()
				defer func() {
					elapsed := uint64(time.Since(started).Nanoseconds())
					stats.QueuedWorkNanos += elapsed
					stats.QueuedWorkMaxNanos = max(stats.QueuedWorkMaxNanos, elapsed)
				}()
			}
			var retireErr error
			// w.DB is the fresh committed store. The hot prune's bounded batch
			// was flushed before this phase, and all checks/writes below remain
			// under the canonical proof, writer locks and settled-prefix fence.
			result, retireErr = rawdb.RetireStateHistoryChunkBucket(ctx, w.DB, bucket)
			return retireErr
		})
		if queued {
			if admitted {
				stats.QueuedAdmitted++
			} else if err == nil {
				stats.QueuedBusy++
			}
			if err != nil {
				stats.QueuedErrors++
			}
		}
		if err != nil {
			reportError(err)
			return stats
		}
		if !admitted {
			stats.Busy++
		} else if result.Retired {
			stats.Retired++
		} else if result.NonEmpty {
			stats.NonEmpty++
		}
	}
	// A completed page resets to the beginning. Busy, nonempty and missing-
	// coverage candidates are revisited instead of becoming a leaked prefix.
	state.cursor = append(state.cursor[:0], page.Next...)
	return stats
}

func (w Worker) historyChunkBucketCovered(ctx context.Context, coverage *snapshotStateDomainCoverageGate, head, first, last uint64) (bool, error) {
	if w.Policy.RetainHotHistory(last, head) {
		return false, nil
	}
	if last < first || last-first+1 != rawdb.StateHistoryChunkBucketBlocks {
		return false, errors.New("pruning: invalid shared history bucket span")
	}
	// Fast path: verify directly from hot StateTxRange rows when all 1,024
	// blocks are still hot. Requiring every block provides a bounded,
	// repeatable proof independent of MaxDeletedHistoryBlock. When hot
	// StateTxRange rows have already been pruned in snap/archive-cold mode,
	// fall back to cold StateTxRange metadata (O(log S)) while still validating
	// every block in [first, last] and authenticating cold coverage via
	// coverage.covers.
	var (
		hotCount    uint64
		hotComplete = true
		hotCorrupt  bool
		previousEnd uint64
		hotByBlock  map[uint64]rawdb.StateTxRange
	)
	err := rawdb.IterateStateTxRangesByBlockRangeBorrowed(w.DB, first, last, func(row *rawdb.StateTxRange) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if row.BlockNum < first || row.BlockNum > last || row.BlockHash == (common.Hash{}) || row.EndTxNum < row.BeginTxNum {
			hotCorrupt = true
			return false, nil
		}
		if hotByBlock == nil {
			hotByBlock = make(map[uint64]rawdb.StateTxRange)
		}
		hotByBlock[row.BlockNum] = *row
		if hotComplete {
			if hotCount >= rawdb.StateHistoryChunkBucketBlocks || row.BlockNum != first+hotCount || (hotCount > 0 && row.BeginTxNum <= previousEnd) {
				hotComplete = false
			} else {
				covered, err := coverage.covers(row.BeginTxNum, row.EndTxNum)
				if err != nil {
					return false, err
				}
				if !covered {
					hotCorrupt = true
					return false, nil
				}
				previousEnd = row.EndTxNum
			}
		}
		hotCount++
		return true, nil
	})
	if err != nil {
		return false, err
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if hotCorrupt {
		return false, nil
	}
	if hotComplete && hotCount == rawdb.StateHistoryChunkBucketBlocks {
		return true, nil
	}

	coldMgr, release, err := w.pinColdManager(coverage)
	if err != nil {
		if errors.Is(err, snapshots.ErrHistoryReadLeaseBusy) {
			return false, nil
		}
		return false, err
	}
	if coldMgr == nil {
		return false, nil
	}
	defer release()

	coldByBlock := make(map[uint64]rawdb.StateTxRange, rawdb.StateHistoryChunkBucketBlocks)
	coldCorrupt := false
	err = coldMgr.IterateStateTxRangesByBlockRangeContext(ctx, first, last, func(row *rawdb.StateTxRange) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if row.BlockNum < first || row.BlockNum > last || row.BlockHash == (common.Hash{}) || row.EndTxNum < row.BeginTxNum {
			coldCorrupt = true
			return false, nil
		}
		if hotRow, ok := hotByBlock[row.BlockNum]; ok && hotRow != *row {
			coldCorrupt = true
			return false, nil
		}
		coldByBlock[row.BlockNum] = *row
		return true, nil
	})
	if err != nil {
		return false, err
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if coldCorrupt {
		return false, nil
	}
	var unionPrevEnd uint64
	for blk := first; blk <= last; blk++ {
		row, ok := coldByBlock[blk]
		if !ok {
			row, ok = hotByBlock[blk]
		}
		if !ok || row.BlockNum != blk || row.BlockHash == (common.Hash{}) || row.EndTxNum < row.BeginTxNum || (blk > first && row.BeginTxNum <= unionPrevEnd) {
			return false, nil
		}
		covered, covErr := coverage.covers(row.BeginTxNum, row.EndTxNum)
		if covErr != nil {
			return false, covErr
		}
		if !covered {
			return false, nil
		}
		unionPrevEnd = row.EndTxNum
		if blk == ^uint64(0) {
			break
		}
	}
	return true, nil
}
