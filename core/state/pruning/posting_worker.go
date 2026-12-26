package pruning

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// DefaultStateChangeIndexPruneIntervalBlocks aligns derived-index sweeps with
// HistoryColdDefaultPruneWindow (65,536 blocks, ~2.3 days) so hot posting and
// directory debt drains regularly without excessive live-tip churn.
const DefaultStateChangeIndexPruneIntervalBlocks uint64 = 65_536

// PostingPruneBoundary is a process-local permission from a successful cold-
// covered hot prune. The proof is captured before pruning, not rebound to the
// current chain when a later posting chunk happens to run.
type PostingPruneBoundary struct {
	PrunedThrough uint64
	ProofHead     uint64
	ProofHash     common.Hash
}

// PostingPruneTimings describes the core callback, including failed attempts.
// Held phases overlap their admission/proof/scan/write children; do not sum all
// phases as exclusive wall time. The worker publishes after the callback exits.
type PostingPruneTimings struct {
	ChainWait, ChainHeld, Admission, Proof, GateHeld time.Duration
}

type PostingPruneChunkOutcome struct {
	Result               rawdb.StateChangePostingPruneChunkResult
	Anchor               common.Hash
	Deferred             bool
	BoundaryChanged      bool
	ProofExpired         bool
	PressureDeferred     bool
	GateDeferred         bool
	DirectoryUnsupported bool
	DebtRelief           bool // actual admission after acquiring writer locks
	Timings              PostingPruneTimings
}

// PostingPruneChunkFunc must reacquire resource admission after owning its
// writer locks. The worker's CanTryAcquire check is only a scheduling hint.
type PostingPruneChunkFunc func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error)

// PostingPruneV4EpochsFunc drops wholly expired v4 posting epochs in O(1) via
// DeleteRange against the latest verified boundary, independent of any active
// cursor traversal. It must reacquire resource admission under writer locks.
type PostingPruneV4EpochsFunc func(context.Context, PostingPruneBoundary) (PostingPruneChunkOutcome, error)

const (
	defaultCursorHintSaveEvery uint64 = 32
	v4EpochDropRetryBackoff           = 10 * time.Second
)

const (
	postingCompactFamilyV4 uint8 = 1 << iota
	postingCompactFamilyDirectory
)

// ErrPostingCompactSliceEmpty may be returned by PostingPruneWorkerConfig.CompactSlice
// to report that a slice had zero SST bytes on disk and required no compaction,
// allowing the worker to advance within the same idle tick until at most one
// non-empty slice is compacted.
var ErrPostingCompactSliceEmpty = errors.New("posting prune: compact slice empty")

type postingPruneIdleContextKey struct{}

// PostingPruneIdleContext reports whether the current posting prune chunk is
// executing in caught-up idle mode (SyncService.IsSyncing() == false).
func PostingPruneIdleContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(postingPruneIdleContextKey{}).(bool)
	return v
}

type PostingPruneWorkerConfig struct {
	Boundary            func() PostingPruneBoundary
	Chunk               PostingPruneChunkFunc
	DirectoryChunk      PostingPruneChunkFunc
	DropV4Epochs        PostingPruneV4EpochsFunc
	CompactSlice        func(ctx context.Context, start, limit []byte) error
	LoadCursorHint      func() []byte
	SaveCursorHint      func([]byte)
	CursorHintSaveEvery uint64
	LoadProbe           func() maintenance.StoragePressure
	HeavyWorkGate       *maintenance.HeavyWorkGate
	SyncActive          func() bool
	IdleLimits          rawdb.StateChangePostingPruneLimits
	Interval            time.Duration
	Limits              rawdb.StateChangePostingPruneLimits
	MinAdvanceBlocks    uint64
	LiveFilterBytes     int
	MetricsNamespace    string
}

// PostingPruneWorker owns a single in-memory sweep. It never writes a manifest
// or persistent cursor authority and must stop before the blockchain/database lifecycle.
type PostingPruneWorker struct {
	cfg                        PostingPruneWorkerConfig
	ctx                        context.Context
	cancel                     context.CancelFunc
	done                       chan struct{}
	mu                         sync.Mutex
	started                    bool
	stopped                    bool
	target                     PostingPruneBoundary
	rejected                   PostingPruneBoundary
	anchor                     common.Hash
	cursor                     []byte
	startCursor                []byte
	pendingHintJump            bool
	wrapped                    bool
	directoryPhase             bool
	liveFilter                 *rawdb.StateChangeLivePostingFilter
	unregisterLiveFilter       func()
	liveFilterReady            bool
	sweepV4PointDeletedRows    uint64
	sweepDirectoryDeletedRows  uint64
	sweepDirectoryDeletedBytes uint64
	sweepDirectoryRangeDeletes uint64
	sweepV4RangeDeletes        uint64
	sweepV4CompactSlices       []rawdb.PhysicalSpaceRange
	sweepV4FullCompactFallback bool
	v4EpochsDroppedThrough     uint64
	v4DropRetryEpoch           uint64
	v4DropRetryAfter           time.Time
	compactPending             bool
	compactFamilies            uint8
	compactSlicesOwned         bool
	compactSliceIdx            int
	compactSlices              []rawdb.PhysicalSpaceRange
	chunksSinceHint            uint64
	completed                  uint64
	gauges                     map[string]*metrics.Gauge
	counts                     map[string]uint64
	lastErrorLog               time.Time
	nextDelay                  time.Duration
}

func NewPostingPruneWorker(cfg PostingPruneWorkerConfig) *PostingPruneWorker {
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.Limits.IsZero() {
		cfg.Limits = rawdb.StateChangePostingPruneLimits{MaxScannedRows: 4096, MaxScannedBytes: 1 << 20, MaxDeleteBytes: 256 << 10, MaxDuration: 10 * time.Millisecond}
	}
	if cfg.MinAdvanceBlocks == 0 {
		cfg.MinAdvanceBlocks = DefaultStateChangeIndexPruneIntervalBlocks
	}
	if cfg.CursorHintSaveEvery == 0 {
		cfg.CursorHintSaveEvery = defaultCursorHintSaveEvery
	}
	if cfg.MetricsNamespace == "" {
		cfg.MetricsNamespace = "state/prune/posting/"
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &PostingPruneWorker{cfg: cfg, ctx: ctx, cancel: cancel, done: make(chan struct{}), gauges: make(map[string]*metrics.Gauge), counts: make(map[string]uint64), nextDelay: cfg.Interval}
	for _, name := range []string{"enabled", "chunks", "sweeps", "errors", "deferred/boundary", "deferred/pressure", "deferred/gate", "deferred/chain", "resets", "proof_refreshes", "scanned/rows", "scanned/bytes", "deleted/rows", "deleted/bytes", "v4/epochs_dropped", "v4/range_deletes", "directory/chunks", "directory/sweeps", "directory/scanned_rows", "directory/scanned_bytes", "directory/deleted_rows", "directory/deleted_bytes", "directory/range_deletes", "directory/unsupported", "directory/live_filter_entries", "compact/slices", "compact/skipped_slices", "compact/passes", "compact/last_ns", "compact/pending", "target/block", "completed/block", "last/duration_ns", "max/duration_ns", "last/scanned_rows", "last/deleted_bytes", "callbacks", "debt_relief/callbacks", "debt_relief/chunks", "debt_relief/deleted_bytes", "idle/chunks"} {
		w.gauges[name] = metrics.GetOrRegisterGauge(normalizePrunerMetricNamespace(cfg.MetricsNamespace)+name, nil)
		w.gauges[name].Update(0)
	}
	for _, phase := range postingPrunePhases {
		for _, kind := range []string{"last_ns", "max_ns", "total_ns"} {
			name := "phase/" + phase + "/" + kind
			w.gauges[name] = metrics.GetOrRegisterGauge(normalizePrunerMetricNamespace(cfg.MetricsNamespace)+name, nil)
			w.gauges[name].Update(0)
		}
	}
	w.gauges["last/recovery_ns"] = metrics.GetOrRegisterGauge(normalizePrunerMetricNamespace(cfg.MetricsNamespace)+"last/recovery_ns", nil)
	w.gauges["last/recovery_ns"].Update(int64(cfg.Interval))
	return w
}

func (w *PostingPruneWorker) Start() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return errors.New("posting prune: worker already stopped")
	}
	if w.started {
		return nil
	}
	if w.cfg.Boundary == nil || w.cfg.Chunk == nil || w.cfg.LoadProbe == nil {
		return errors.New("posting prune: missing safety callback")
	}
	limits := w.cfg.Limits
	if limits.MaxScannedRows == 0 || limits.MaxScannedBytes == 0 || limits.MaxDeleteBytes == 0 || limits.MaxDuration <= 0 {
		return errors.New("posting prune: invalid chunk limits")
	}
	w.started = true
	w.gauges["enabled"].Update(1)
	go w.loop()
	return nil
}

func (w *PostingPruneWorker) Stop() error {
	w.mu.Lock()
	w.stopped = true
	w.cancel()
	started := w.started
	if !started {
		w.releaseLiveFilter()
	}
	w.mu.Unlock()
	if started {
		<-w.done
	}
	w.gauges["enabled"].Update(0)
	return nil
}

func (w *PostingPruneWorker) loop() {
	defer func() {
		if w.cfg.SaveCursorHint != nil && !w.directoryPhase && !w.pendingHintJump && len(w.cursor) > 0 {
			w.cfg.SaveCursorHint(bytes.Clone(w.cursor))
		}
		w.releaseLiveFilter()
		close(w.done)
	}()
	for {
		if err := w.runChunk(w.ctx); err != nil && w.ctx.Err() == nil && time.Since(w.lastErrorLog) >= time.Minute {
			log.Warn("Posting prune chunk failed; retaining cursor", "err", err)
			w.lastErrorLog = time.Now()
		}
		timer := time.NewTimer(w.nextDelay)
		select {
		case <-w.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// postingPruneRecovery leaves 49 times the actual writer-lock hold as recovery:
// a completed work/recovery pair targets at most 2% chain-lock duty. Queueing
// for the lock consumes no exclusive work budget. Healthy productive chunks
// can retry every 250ms; missing timing and no-progress attempts keep the
// configured retry interval. Slow failures also receive their measured rest.
// This does not bound the latency of a single engine I/O or lock wait.
func postingPruneRecovery(interval, held time.Duration, productive bool) time.Duration {
	if held <= 0 {
		return interval
	}
	minimum := interval
	if productive {
		minimum = min(minimum, 250*time.Millisecond)
	}
	if held > time.Duration(math.MaxInt64/49) {
		return time.Duration(math.MaxInt64)
	}
	return max(minimum, held*49)
}

// postingPruneRecoveryForMode relaxes the 2% catch-up duty cap while caught up
// (SyncActive() == false), targeting at most 20% chain-lock duty normally and
// 10% under compaction debt relief so posting backlog drains without hurting
// 3-second live block import.
func postingPruneRecoveryForMode(interval, held time.Duration, productive, idle, debtRelief bool) time.Duration {
	if !idle {
		return postingPruneRecovery(interval, held, productive)
	}
	if held <= 0 {
		return interval
	}
	mult := time.Duration(4)
	floor := 50 * time.Millisecond
	if debtRelief {
		mult = 9
		floor = 100 * time.Millisecond
	}
	minimum := interval
	if productive {
		minimum = min(minimum, floor)
	}
	if held > time.Duration(math.MaxInt64)/mult {
		return time.Duration(math.MaxInt64)
	}
	return max(minimum, held*mult)
}

func (w *PostingPruneWorker) add(name string, n uint64) {
	w.counts[name] += n
	w.gauges[name].Update(prunerUintGauge(w.counts[name]))
}

// PostingPrunePressureReady is shared by the scheduling precheck and the
// locked admission callback. Both apply exactly the same thresholds.
func PostingPrunePressureReady(p maintenance.StoragePressure, now time.Time) bool {
	ready, _ := PostingPrunePressureAdmission(p, now)
	return ready
}

// PostingPrunePressureAdmission distinguishes ordinary admission from bounded
// debt relief. A large absolute debt is not proof of saturated foreground I/O:
// retaining obsolete postings forever also sustains compaction work. Require
// stricter device health for relief, without bypassing any hard engine limit,
// the actual maintenance lease, chunk budget or canonical deletion proof.
func PostingPrunePressureAdmission(p maintenance.StoragePressure, now time.Time) (ready, debtRelief bool) {
	fresh := func(t time.Time) bool {
		age := now.Sub(t)
		return !t.IsZero() && age >= -time.Second && age <= 15*time.Second
	}
	if !p.Available || !fresh(p.SampledAt) || !p.DeviceAvailable || !fresh(p.DeviceSampledAt) ||
		p.HardLimitReached(now) || p.L0Sublevels >= 8 || p.DeviceAwait < 0 {
		return false, false
	}
	if p.CompactionDebt >= 32<<30 {
		ready = p.DeviceAwait <= 2*time.Millisecond && p.DeviceQueueMilli <= 16_000
		return ready, ready
	}
	return p.DeviceAwait <= 5*time.Millisecond && p.DeviceQueueMilli <= 32_000, false
}

// PostingPruneV4EpochPressureReady is shared by the scheduling precheck and
// locked admission callback for O(1) v4 epoch DeleteRange drops. Because an
// epoch drop performs one probe seek and at most one range tombstone once per
// 65,536 blocks while directly relieving history compaction debt, it defers
// only on unavailable/stale engine telemetry or hard write-stall limits rather
// than routine L0 sublevel depth.
func PostingPruneV4EpochPressureReady(p maintenance.StoragePressure, now time.Time) bool {
	if !p.Available || p.SampledAt.IsZero() {
		return false
	}
	age := now.Sub(p.SampledAt)
	if age < -time.Second || age > 15*time.Second {
		return false
	}
	return !p.HardLimitReached(now)
}

func (w *PostingPruneWorker) initLiveFilter() {
	w.releaseLiveFilter()
	f := rawdb.NewStateChangeLivePostingFilter(w.cfg.LiveFilterBytes)
	w.liveFilter = f
	w.unregisterLiveFilter = rawdb.RegisterLivePostingFilter(f)
	w.liveFilterReady = false
}

func (w *PostingPruneWorker) releaseLiveFilter() {
	if w.unregisterLiveFilter != nil {
		w.unregisterLiveFilter()
		w.unregisterLiveFilter = nil
	}
	w.liveFilter = nil
	w.liveFilterReady = false
	if g := w.gauges["directory/live_filter_entries"]; g != nil {
		g.Update(0)
	}
}

func postingCompactSlicesForFamilies(families uint8) []rawdb.PhysicalSpaceRange {
	return postingCompactSlicesForFamiliesWithV4(families, nil, true)
}

func postingCompactSlicesForFamiliesWithV4(families uint8, v4Slices []rawdb.PhysicalSpaceRange, v4FullFallback bool) []rawdb.PhysicalSpaceRange {
	if families == 0 {
		return nil
	}
	if families == postingCompactFamilyV4 {
		if !v4FullFallback && len(v4Slices) > 0 {
			return append([]rawdb.PhysicalSpaceRange(nil), v4Slices...)
		}
		v4Start, v4End := rawdb.StateHistoryPostingV4KeyspaceBounds()
		return []rawdb.PhysicalSpaceRange{{
			Name:  "state_change_posting_v4",
			Start: v4Start,
			End:   v4End,
		}}
	}
	all := rawdb.StateHistoryPostingCompactSlices()
	out := make([]rawdb.PhysicalSpaceRange, 0, len(all)+len(v4Slices))
	for _, s := range all {
		switch s.Name {
		case "state_change_posting_v4":
			if families&postingCompactFamilyV4 != 0 {
				if !v4FullFallback && len(v4Slices) > 0 {
					out = append(out, v4Slices...)
				} else {
					out = append(out, s)
				}
			}
		default:
			if families&postingCompactFamilyDirectory != 0 {
				out = append(out, s)
			}
		}
	}
	return out
}

func v4CompactSlicesForResult(res rawdb.StateChangePostingPruneChunkResult, fallbackEndEpoch uint64) (slices []rawdb.PhysicalSpaceRange, fullFallback bool) {
	if res.V4RangeDeletes == 0 && res.RowsDeleted == 0 {
		return nil, false
	}
	var merged []rawdb.PhysicalSpaceRange
	if res.V4RangeDeletes > 0 {
		if res.V4DeletedEndEpoch > res.V4DeletedStartEpoch {
			perEpoch, err := rawdb.StateHistoryPostingV4EpochCompactSlices(res.V4DeletedStartEpoch, res.V4DeletedEndEpoch)
			if err != nil || len(perEpoch) == 0 {
				return nil, true
			}
			merged = coalesceV4CompactSlices(merged, perEpoch)
		} else if fallbackEndEpoch > 0 {
			bounded, err := rawdb.StateHistoryPostingV4EpochCompactSlice(0, fallbackEndEpoch)
			if err != nil {
				return nil, true
			}
			merged = coalesceV4CompactSlices(merged, []rawdb.PhysicalSpaceRange{bounded})
		} else {
			return nil, true
		}
	}
	if res.RowsDeleted > 0 {
		if res.V4PointEndEpoch > res.V4PointStartEpoch {
			perEpoch, err := rawdb.StateHistoryPostingV4EpochCompactSlices(res.V4PointStartEpoch, res.V4PointEndEpoch)
			if err != nil || len(perEpoch) == 0 {
				return nil, true
			}
			merged = coalesceV4CompactSlices(merged, perEpoch)
		} else if fallbackEndEpoch > 0 {
			bounded, err := rawdb.StateHistoryPostingV4EpochCompactSlice(0, fallbackEndEpoch)
			if err != nil {
				return nil, true
			}
			merged = coalesceV4CompactSlices(merged, []rawdb.PhysicalSpaceRange{bounded})
		} else {
			return nil, true
		}
	}
	if len(merged) == 0 {
		return nil, true
	}
	return merged, false
}

func compactSliceCovers(outer, inner rawdb.PhysicalSpaceRange) bool {
	return outer.Name == inner.Name &&
		bytes.Compare(outer.Start, inner.Start) <= 0 &&
		bytes.Compare(outer.End, inner.End) >= 0
}

func appendUncoveredCompactSlices(dst []rawdb.PhysicalSpaceRange, pendingStart int, added []rawdb.PhysicalSpaceRange) []rawdb.PhysicalSpaceRange {
	if pendingStart < 0 {
		pendingStart = 0
	}
	if pendingStart > len(dst) {
		pendingStart = len(dst)
	}
	for _, cand := range added {
		if !rawdb.IsValidStateHistoryPostingCompactRange(cand.Start, cand.End) {
			continue
		}
		covered := false
		for i := pendingStart; i < len(dst); i++ {
			if compactSliceCovers(dst[i], cand) {
				covered = true
				break
			}
		}
		if !covered {
			dst = append(dst, cand)
		}
	}
	return dst
}

func coalesceV4CompactSlices(groups ...[]rawdb.PhysicalSpaceRange) []rawdb.PhysicalSpaceRange {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	if total == 0 {
		return nil
	}
	all := make([]rawdb.PhysicalSpaceRange, 0, total)
	for _, g := range groups {
		for _, s := range g {
			if s.Name == "state_change_posting_v4" && rawdb.IsValidStateHistoryPostingCompactRange(s.Start, s.End) {
				all = append(all, s)
			}
		}
	}
	if len(all) == 0 {
		return nil
	}
	sort.Slice(all, func(i, j int) bool {
		if cmp := bytes.Compare(all[i].Start, all[j].Start); cmp != 0 {
			return cmp < 0
		}
		// Wider slice first at equal Start so it absorbs narrower duplicates.
		return bytes.Compare(all[i].End, all[j].End) > 0
	})
	out := all[:0]
	for _, cand := range all {
		covered := false
		for _, kept := range out {
			if compactSliceCovers(kept, cand) {
				covered = true
				break
			}
		}
		if !covered {
			out = append(out, cand)
		}
	}
	return out
}

func (w *PostingPruneWorker) recordSweepV4Result(res rawdb.StateChangePostingPruneChunkResult, fallbackEndEpoch uint64) {
	if res.V4RangeDeletes == 0 && res.RowsDeleted == 0 {
		return
	}
	slices, full := v4CompactSlicesForResult(res, fallbackEndEpoch)
	if full {
		w.sweepV4FullCompactFallback = true
		w.sweepV4CompactSlices = nil
		return
	}
	if !w.sweepV4FullCompactFallback && len(slices) > 0 {
		w.sweepV4CompactSlices = coalesceV4CompactSlices(w.sweepV4CompactSlices, slices)
	}
}

func (w *PostingPruneWorker) clearCompaction() {
	w.compactPending = false
	w.compactSliceIdx = 0
	w.compactFamilies = 0
	if w.compactSlicesOwned {
		w.compactSlices = nil
		w.compactSlicesOwned = false
	}
	if g := w.gauges["compact/pending"]; g != nil {
		g.Update(0)
	}
}

func (w *PostingPruneWorker) clearSweep() {
	w.target = PostingPruneBoundary{}
	w.anchor = common.Hash{}
	w.cursor = nil
	w.startCursor = nil
	w.pendingHintJump = false
	w.wrapped = false
	w.directoryPhase = false
	w.sweepV4PointDeletedRows = 0
	w.sweepDirectoryDeletedRows = 0
	w.sweepDirectoryDeletedBytes = 0
	w.sweepDirectoryRangeDeletes = 0
	w.sweepV4RangeDeletes = 0
	w.sweepV4CompactSlices = nil
	w.sweepV4FullCompactFallback = false
	w.chunksSinceHint = 0
	w.releaseLiveFilter()
	w.gauges["target/block"].Update(0)
}

func (w *PostingPruneWorker) enterDirectoryPhase() {
	w.directoryPhase = true
	w.cursor = nil
	if w.liveFilter != nil {
		w.liveFilterReady = true
		w.gauges["directory/live_filter_entries"].Update(prunerUintGauge(w.liveFilter.Entries()))
	}
}

func (w *PostingPruneWorker) finishSweep() {
	var families uint8
	if w.sweepV4RangeDeletes > 0 || w.sweepV4PointDeletedRows > 0 {
		families |= postingCompactFamilyV4
	}
	if w.sweepDirectoryDeletedRows > 0 || w.sweepDirectoryDeletedBytes > 0 || w.sweepDirectoryRangeDeletes > 0 {
		families |= postingCompactFamilyDirectory
	}
	sweepV4Slices := w.sweepV4CompactSlices
	sweepV4FullFallback := w.sweepV4FullCompactFallback
	w.completed = w.target.PrunedThrough
	w.gauges["completed/block"].Update(prunerUintGauge(w.completed))
	w.add("sweeps", 1)
	log.Info("Bounded posting-only sweep completed", "prunedThrough", w.completed, "deletedLogicalBytes", w.counts["deleted/bytes"], "v4EpochsDropped", w.counts["v4/epochs_dropped"], "v4RangeDeletes", w.counts["v4/range_deletes"], "chunks", w.counts["chunks"], "directoryDeletedBytes", w.counts["directory/deleted_bytes"], "directoryRangeDeletes", w.counts["directory/range_deletes"], "directoryChunks", w.counts["directory/chunks"])
	w.clearSweep()
	if w.cfg.CompactSlice != nil && families != 0 {
		var pendingV4Slices []rawdb.PhysicalSpaceRange
		if w.compactPending {
			if w.compactSlicesOwned && len(w.compactSlices) > 0 {
				if w.compactSliceIdx < len(w.compactSlices) {
					pendingV4Slices = coalesceV4CompactSlices(w.compactSlices[w.compactSliceIdx:])
				}
				inherited := w.compactFamilies
				if len(pendingV4Slices) == 0 {
					inherited &^= postingCompactFamilyV4
				}
				families |= inherited
			} else {
				families |= w.compactFamilies
			}
		}
		if len(w.compactSlices) == 0 || w.compactSlicesOwned {
			mergedV4 := coalesceV4CompactSlices(pendingV4Slices, sweepV4Slices)
			v4Full := sweepV4FullFallback || (families&postingCompactFamilyV4 != 0 && len(mergedV4) == 0)
			w.compactSlices = postingCompactSlicesForFamiliesWithV4(families, mergedV4, v4Full)
			w.compactSlicesOwned = true
		}
		w.compactFamilies = families
		w.compactPending = true
		w.compactSliceIdx = 0
		w.gauges["compact/pending"].Update(1)
	}
}

func (w *PostingPruneWorker) runCompactSlice(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !PostingPrunePressureReady(w.cfg.LoadProbe(), time.Now()) {
		w.add("deferred/pressure", 1)
		return nil
	}
	if len(w.compactSlices) == 0 {
		families := w.compactFamilies
		if families == 0 {
			families = postingCompactFamilyV4 | postingCompactFamilyDirectory
		}
		w.compactSlices = postingCompactSlicesForFamilies(families)
		w.compactSlicesOwned = true
	}
	for w.compactSliceIdx < len(w.compactSlices) {
		if err := ctx.Err(); err != nil {
			return err
		}
		slice := w.compactSlices[w.compactSliceIdx]
		started := time.Now()
		err := w.cfg.CompactSlice(ctx, slice.Start, slice.End)
		if errors.Is(err, ErrPostingCompactSliceEmpty) {
			w.compactSliceIdx++
			w.add("compact/skipped_slices", 1)
			continue
		}
		if err != nil {
			if ctx.Err() == nil {
				w.add("errors", 1)
				w.nextDelay = max(w.cfg.Interval, time.Second)
			}
			return err
		}
		elapsed := time.Since(started)
		w.compactSliceIdx++
		w.add("compact/slices", 1)
		w.gauges["compact/last_ns"].Update(int64(elapsed))
		w.nextDelay = max(w.cfg.Interval, min(elapsed, 10*time.Second))
		break
	}
	if w.compactSliceIdx >= len(w.compactSlices) {
		w.compactPending = false
		w.compactSliceIdx = 0
		w.compactFamilies = 0
		if w.compactSlicesOwned {
			w.compactSlices = nil
			w.compactSlicesOwned = false
		}
		w.gauges["compact/pending"].Update(0)
		w.add("compact/passes", 1)
		log.Info("Idle posting/directory slice compaction completed", "slices", w.counts["compact/slices"], "skipped", w.counts["compact/skipped_slices"], "passes", w.counts["compact/passes"])
	}
	return nil
}

// runChunk is owned by loop; tests call it only without a running lifecycle.
func (w *PostingPruneWorker) runChunk(ctx context.Context) error {
	w.nextDelay = w.cfg.Interval
	defer func() { w.gauges["last/recovery_ns"].Update(int64(w.nextDelay)) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	boundary := w.cfg.Boundary()
	latestExpiredEndEpoch := rawdb.StateChangePostingExpiredEndEpoch(boundary.PrunedThrough)
	if boundary.PrunedThrough < w.target.PrunedThrough || boundary.PrunedThrough < w.completed || latestExpiredEndEpoch < w.v4EpochsDroppedThrough {
		w.clearSweep()
		w.clearCompaction()
		w.completed = 0
		w.v4EpochsDroppedThrough = 0
		w.v4DropRetryEpoch = 0
		w.v4DropRetryAfter = time.Time{}
		w.gauges["completed/block"].Update(0)
		w.add("resets", 1)
		w.rejected = boundary
		w.add("deferred/boundary", 1)
		return nil
	}
	if boundary.PrunedThrough == 0 || boundary.ProofHead < boundary.PrunedThrough || boundary.ProofHash == (common.Hash{}) || boundary == w.rejected {
		if w.target.PrunedThrough != 0 || w.completed != 0 || w.v4EpochsDroppedThrough != 0 {
			w.clearSweep()
			w.clearCompaction()
			w.completed = 0
			w.v4EpochsDroppedThrough = 0
			w.v4DropRetryEpoch = 0
			w.v4DropRetryAfter = time.Time{}
			w.gauges["completed/block"].Update(0)
			w.add("resets", 1)
		}
		w.rejected = boundary
		w.add("deferred/boundary", 1)
		return nil
	}
	if w.cfg.DropV4Epochs != nil && latestExpiredEndEpoch > 0 && latestExpiredEndEpoch > w.v4EpochsDroppedThrough {
		if latestExpiredEndEpoch != w.v4DropRetryEpoch || w.v4DropRetryAfter.IsZero() || !time.Now().Before(w.v4DropRetryAfter) {
			return w.runDropV4Epochs(ctx, boundary, latestExpiredEndEpoch)
		}
	}
	if w.target.PrunedThrough == 0 {
		if w.compactPending && w.cfg.CompactSlice != nil {
			if w.cfg.SyncActive != nil && !w.cfg.SyncActive() {
				return w.runCompactSlice(ctx)
			}
		}
		if boundary.PrunedThrough <= w.completed || (w.completed > 0 && boundary.PrunedThrough-w.completed < w.cfg.MinAdvanceBlocks) {
			return nil
		}
		w.target = boundary
		w.wrapped = false
		w.directoryPhase = false
		w.startCursor = nil
		w.pendingHintJump = false
		w.cursor = nil
		w.sweepV4PointDeletedRows = 0
		w.sweepDirectoryDeletedRows = 0
		w.sweepDirectoryDeletedBytes = 0
		w.sweepDirectoryRangeDeletes = 0
		w.sweepV4RangeDeletes = 0
		w.sweepV4CompactSlices = nil
		w.sweepV4FullCompactFallback = false
		w.chunksSinceHint = 0
		if w.cfg.LoadCursorHint != nil {
			if hint := w.cfg.LoadCursorHint(); rawdb.IsValidStateChangePostingCursor(hint) {
				w.startCursor = bytes.Clone(hint)
				w.pendingHintJump = true
			}
		}
		if w.cfg.DirectoryChunk != nil {
			w.initLiveFilter()
		}
		w.gauges["target/block"].Update(prunerUintGauge(boundary.PrunedThrough))
	}
	if !PostingPrunePressureReady(w.cfg.LoadProbe(), time.Now()) {
		w.add("deferred/pressure", 1)
		return nil
	}
	idle := w.cfg.SyncActive != nil && !w.cfg.SyncActive()
	if !idle && !w.cfg.HeavyWorkGate.CanTryAcquire() {
		w.add("deferred/gate", 1)
		return nil
	}
	started := time.Now()
	chunkFn := w.cfg.Chunk
	chunkLimits := w.cfg.Limits
	if idle && !w.cfg.IdleLimits.IsZero() {
		chunkLimits = w.cfg.IdleLimits
	}
	if w.directoryPhase {
		chunkFn = w.cfg.DirectoryChunk
		chunkLimits.StopKeyInclusive = nil
		if w.liveFilter != nil && w.liveFilterReady {
			chunkLimits.LiveFilter = w.liveFilter
		}
	} else {
		chunkLimits.LiveFilter = w.liveFilter
		if w.pendingHintJump {
			chunkLimits.MaxScannedRows = 1
			chunkLimits.StopKeyInclusive = nil
		} else if w.wrapped && len(w.startCursor) > 0 {
			chunkLimits.StopKeyInclusive = w.startCursor
		}
	}
	chunkCtx := ctx
	if idle {
		chunkCtx = context.WithValue(ctx, postingPruneIdleContextKey{}, true)
	}
	out, err := chunkFn(chunkCtx, w.target, w.anchor, w.cursor, chunkLimits)
	elapsed := time.Since(started)
	productive := err == nil && !out.Deferred && !out.PressureDeferred && !out.GateDeferred && !out.BoundaryChanged && !out.ProofExpired && !out.DirectoryUnsupported && (out.Result.RowsScanned > 0 || out.Result.V4RangeDeletes > 0 || out.Result.DirectoryRangeDeletes > 0)
	w.nextDelay = postingPruneRecoveryForMode(w.cfg.Interval, out.Timings.ChainHeld, productive, idle, out.DebtRelief)
	w.add("callbacks", 1)
	if idle && productive {
		w.add("idle/chunks", 1)
	}
	if out.DebtRelief {
		w.add("debt_relief/callbacks", 1)
	}
	w.recordPhases(out)
	w.gauges["last/duration_ns"].Update(int64(elapsed))
	if uint64(elapsed) > w.counts["max/duration_ns"] {
		w.counts["max/duration_ns"] = uint64(elapsed)
		w.gauges["max/duration_ns"].Update(int64(elapsed))
	}
	w.add("scanned/rows", out.Result.RowsScanned)
	w.add("scanned/bytes", out.Result.BytesScanned)
	w.gauges["last/scanned_rows"].Update(prunerUintGauge(out.Result.RowsScanned))
	w.gauges["last/deleted_bytes"].Update(0)
	if err != nil {
		if ctx.Err() == nil {
			w.add("errors", 1)
		}
		return err
	}
	if out.PressureDeferred {
		w.add("deferred/pressure", 1)
		return nil
	}
	if out.GateDeferred {
		w.add("deferred/gate", 1)
		return nil
	}
	if out.BoundaryChanged {
		w.rejected = w.target
		w.clearSweep()
		w.clearCompaction()
		w.completed = 0
		w.v4EpochsDroppedThrough = 0
		w.v4DropRetryEpoch = 0
		w.v4DropRetryAfter = time.Time{}
		w.gauges["completed/block"].Update(0)
		w.add("resets", 1)
		return nil
	}
	if out.ProofExpired {
		latest := w.cfg.Boundary()
		if latest.PrunedThrough < w.target.PrunedThrough || latest.PrunedThrough < w.completed ||
			latest.PrunedThrough == 0 || latest.ProofHead < latest.PrunedThrough ||
			latest.ProofHash == (common.Hash{}) || latest == w.rejected {
			w.rejected = latest
			w.clearSweep()
			w.clearCompaction()
			w.completed = 0
			w.v4EpochsDroppedThrough = 0
			w.v4DropRetryEpoch = 0
			w.v4DropRetryAfter = time.Time{}
			w.gauges["completed/block"].Update(0)
			w.add("resets", 1)
			return nil
		}
		if latest.ProofHead > w.target.ProofHead {
			w.target.ProofHead = latest.ProofHead
			w.target.ProofHash = latest.ProofHash
			if w.anchor != (common.Hash{}) {
				w.anchor = latest.ProofHash
			}
			w.add("proof_refreshes", 1)
			w.nextDelay = min(w.cfg.Interval, 250*time.Millisecond)
			return nil
		}
		w.add("deferred/boundary", 1)
		return nil
	}
	if out.Deferred {
		w.add("deferred/chain", 1)
		return nil
	}
	if w.directoryPhase {
		if out.DirectoryUnsupported {
			w.add("directory/unsupported", 1)
			w.finishSweep()
			return nil
		}
		w.anchor = out.Anchor
		w.cursor = append(w.cursor[:0], out.Result.NextCursor...)
		w.sweepDirectoryDeletedRows += out.Result.RowsDeleted
		w.sweepDirectoryDeletedBytes += out.Result.BytesDeleted
		w.sweepDirectoryRangeDeletes += out.Result.DirectoryRangeDeletes
		w.add("directory/chunks", 1)
		w.add("directory/scanned_rows", out.Result.RowsScanned)
		w.add("directory/scanned_bytes", out.Result.BytesScanned)
		w.add("directory/deleted_rows", out.Result.RowsDeleted)
		w.add("directory/deleted_bytes", out.Result.BytesDeleted)
		w.add("directory/range_deletes", out.Result.DirectoryRangeDeletes)
		if out.DebtRelief {
			w.add("debt_relief/chunks", 1)
			w.add("debt_relief/deleted_bytes", out.Result.BytesDeleted)
		}
		w.gauges["last/deleted_bytes"].Update(prunerUintGauge(out.Result.BytesDeleted))
		if out.Result.Complete {
			w.add("directory/sweeps", 1)
			w.finishSweep()
		}
		return nil
	}
	if w.pendingHintJump {
		w.pendingHintJump = false
		w.anchor = out.Anchor
		w.sweepV4PointDeletedRows += out.Result.RowsDeleted
		w.sweepV4RangeDeletes += out.Result.V4RangeDeletes
		w.recordSweepV4Result(out.Result, rawdb.StateChangePostingExpiredEndEpoch(w.target.PrunedThrough))
		w.add("chunks", 1)
		w.add("deleted/rows", out.Result.RowsDeleted)
		w.add("deleted/bytes", out.Result.BytesDeleted)
		w.add("v4/epochs_dropped", out.Result.V4EpochsDropped)
		w.add("v4/range_deletes", out.Result.V4RangeDeletes)
		if out.DebtRelief {
			w.add("debt_relief/chunks", 1)
			w.add("debt_relief/deleted_bytes", out.Result.BytesDeleted)
		}
		w.gauges["last/deleted_bytes"].Update(prunerUintGauge(out.Result.BytesDeleted))
		if out.Result.Complete {
			w.startCursor = nil
			w.wrapped = false
			w.chunksSinceHint = 0
			if w.cfg.SaveCursorHint != nil {
				w.cfg.SaveCursorHint(nil)
			}
			if w.cfg.DirectoryChunk != nil {
				w.enterDirectoryPhase()
				return nil
			}
			w.finishSweep()
			return nil
		}
		if w.anchor == (common.Hash{}) || (len(out.Result.NextCursor) > 0 && bytes.Compare(out.Result.NextCursor, w.startCursor) >= 0) {
			w.startCursor = nil
			w.cursor = append(w.cursor[:0], out.Result.NextCursor...)
			return nil
		}
		w.cursor = bytes.Clone(w.startCursor)
		return nil
	}
	w.anchor = out.Anchor
	w.cursor = append(w.cursor[:0], out.Result.NextCursor...)
	w.sweepV4PointDeletedRows += out.Result.RowsDeleted
	w.sweepV4RangeDeletes += out.Result.V4RangeDeletes
	w.recordSweepV4Result(out.Result, rawdb.StateChangePostingExpiredEndEpoch(w.target.PrunedThrough))
	w.add("chunks", 1)
	w.add("deleted/rows", out.Result.RowsDeleted)
	w.add("deleted/bytes", out.Result.BytesDeleted)
	w.add("v4/epochs_dropped", out.Result.V4EpochsDropped)
	w.add("v4/range_deletes", out.Result.V4RangeDeletes)
	if out.DebtRelief {
		w.add("debt_relief/chunks", 1)
		w.add("debt_relief/deleted_bytes", out.Result.BytesDeleted)
	}
	w.gauges["last/deleted_bytes"].Update(prunerUintGauge(out.Result.BytesDeleted))
	if out.Result.Complete {
		if len(w.startCursor) > 0 && !w.wrapped {
			w.wrapped = true
			w.cursor = nil
			w.chunksSinceHint = 0
			return nil
		}
		w.startCursor = nil
		w.wrapped = false
		w.chunksSinceHint = 0
		if w.cfg.SaveCursorHint != nil {
			w.cfg.SaveCursorHint(nil)
		}
		if w.cfg.DirectoryChunk != nil {
			w.enterDirectoryPhase()
			return nil
		}
		w.finishSweep()
		return nil
	}
	w.chunksSinceHint++
	if w.cfg.SaveCursorHint != nil && w.chunksSinceHint >= w.cfg.CursorHintSaveEvery {
		w.chunksSinceHint = 0
		w.cfg.SaveCursorHint(bytes.Clone(w.cursor))
	}
	return nil
}

var postingPrunePhases = [...]string{"chain_wait", "chain_held", "admission", "proof", "gate_held", "scan", "write"}

func (w *PostingPruneWorker) runDropV4Epochs(ctx context.Context, boundary PostingPruneBoundary, latestExpiredEndEpoch uint64) error {
	if !PostingPruneV4EpochPressureReady(w.cfg.LoadProbe(), time.Now()) {
		w.add("deferred/pressure", 1)
		return nil
	}
	idle := w.cfg.SyncActive != nil && !w.cfg.SyncActive()
	if !idle && !w.cfg.HeavyWorkGate.CanTryAcquire() {
		w.add("deferred/gate", 1)
		return nil
	}
	chunkCtx := ctx
	if idle {
		chunkCtx = context.WithValue(ctx, postingPruneIdleContextKey{}, true)
	}
	started := time.Now()
	out, err := w.cfg.DropV4Epochs(chunkCtx, boundary)
	elapsed := time.Since(started)
	productive := err == nil && !out.Deferred && !out.PressureDeferred && !out.GateDeferred && !out.BoundaryChanged && !out.ProofExpired && out.Result.V4RangeDeletes > 0
	w.nextDelay = postingPruneRecoveryForMode(w.cfg.Interval, out.Timings.ChainHeld, productive, idle, false)
	w.add("callbacks", 1)
	w.recordPhases(out)
	w.gauges["last/duration_ns"].Update(int64(elapsed))
	if uint64(elapsed) > w.counts["max/duration_ns"] {
		w.counts["max/duration_ns"] = uint64(elapsed)
		w.gauges["max/duration_ns"].Update(int64(elapsed))
	}
	if err != nil {
		if ctx.Err() == nil {
			w.add("errors", 1)
			w.v4DropRetryEpoch = latestExpiredEndEpoch
			w.v4DropRetryAfter = time.Now().Add(v4EpochDropRetryBackoff)
		}
		return err
	}
	if out.PressureDeferred {
		w.add("deferred/pressure", 1)
		return nil
	}
	if out.GateDeferred {
		w.add("deferred/gate", 1)
		return nil
	}
	if out.BoundaryChanged {
		w.rejected = boundary
		w.clearSweep()
		w.clearCompaction()
		w.completed = 0
		w.v4EpochsDroppedThrough = 0
		w.v4DropRetryEpoch = 0
		w.v4DropRetryAfter = time.Time{}
		w.gauges["completed/block"].Update(0)
		w.add("resets", 1)
		return nil
	}
	if out.ProofExpired {
		w.add("deferred/boundary", 1)
		w.v4DropRetryEpoch = latestExpiredEndEpoch
		w.v4DropRetryAfter = time.Now().Add(v4EpochDropRetryBackoff)
		return nil
	}
	if out.Deferred {
		w.add("deferred/chain", 1)
		w.v4DropRetryEpoch = latestExpiredEndEpoch
		w.v4DropRetryAfter = time.Now().Add(v4EpochDropRetryBackoff)
		return nil
	}
	w.v4EpochsDroppedThrough = latestExpiredEndEpoch
	w.v4DropRetryEpoch = 0
	w.v4DropRetryAfter = time.Time{}
	if out.Result.V4RangeDeletes > 0 {
		w.sweepV4RangeDeletes += out.Result.V4RangeDeletes
		w.add("v4/epochs_dropped", out.Result.V4EpochsDropped)
		w.add("v4/range_deletes", out.Result.V4RangeDeletes)
		log.Info("Dropped expired v4 state-change posting epochs",
			"prunedThrough", boundary.PrunedThrough,
			"endEpoch", latestExpiredEndEpoch,
			"epochsDropped", out.Result.V4EpochsDropped,
			"elapsed", elapsed)
		if w.target.PrunedThrough != 0 {
			w.recordSweepV4Result(out.Result, latestExpiredEndEpoch)
		} else if w.cfg.CompactSlice != nil {
			v4Slices, v4Full := v4CompactSlicesForResult(out.Result, latestExpiredEndEpoch)
			if v4Full {
				v4Slices = postingCompactSlicesForFamilies(postingCompactFamilyV4)
			}
			if !w.compactPending {
				w.compactFamilies = postingCompactFamilyV4
				w.compactSlices = v4Slices
				w.compactSlicesOwned = true
				w.compactPending = true
				w.compactSliceIdx = 0
				w.gauges["compact/pending"].Update(1)
			} else if w.compactSlicesOwned {
				w.compactFamilies |= postingCompactFamilyV4
				w.compactSlices = appendUncoveredCompactSlices(w.compactSlices, w.compactSliceIdx, v4Slices)
			}
		}
	}
	return nil
}

func (w *PostingPruneWorker) recordPhases(out PostingPruneChunkOutcome) {
	values := [...]time.Duration{out.Timings.ChainWait, out.Timings.ChainHeld, out.Timings.Admission,
		out.Timings.Proof, out.Timings.GateHeld, out.Result.ScanDuration, out.Result.WriteDuration}
	for i, phase := range postingPrunePhases {
		value := uint64(max(0, values[i]))
		prefix := "phase/" + phase + "/"
		w.gauges[prefix+"last_ns"].Update(prunerUintGauge(value))
		w.add(prefix+"total_ns", value)
		if value > w.counts[prefix+"max_ns"] {
			w.counts[prefix+"max_ns"] = value
			w.gauges[prefix+"max_ns"].Update(prunerUintGauge(value))
		}
	}
}
