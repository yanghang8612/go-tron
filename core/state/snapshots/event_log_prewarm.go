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

	maxEventLogPrewarmWarnLogs = 5
)

var eventLogPrewarmBytesPerSec atomic.Int64

func init() {
	eventLogPrewarmBytesPerSec.Store(DefaultEventLogPrewarmBytesPerSec)
}

// StartEventLogVerificationPrewarm starts a single gentle background worker
// that pre-authenticates persistent event-log-index companion proofs from
// newest to oldest into the manager's in-memory verification cache. This
// preserves full post-restart SHA-256 content authentication while eliminating
// multi-second synchronous first-touch hashing spikes on cold eth_getLogs RPCs.
//
// The returned stop function cancels and waits for the worker to exit. Calling
// Manager.Close also stops and joins the worker cleanly.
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
		return indexRefs[i].FromTxNum > indexRefs[j].FromTxNum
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

		var (
			verifiedCount int
			skippedCount  int
			errCount      int
			warnedCount   int
			totalBytes    uint64
		)
		for _, indexRef := range indexRefs {
			if runCtx.Err() != nil {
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
	}()

	var stopOnce sync.Once
	return func() {
		stopOnce.Do(func() {
			cancel()
			<-done
		})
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
