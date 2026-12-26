package pruning

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

var log = gtronlog.NewModule("state/pruning")

const (
	defaultInterval = time.Minute
	// Sync can become active after the lifecycle's initial pass has already
	// crossed its one-shot catch-up check. Poll while the read/verification
	// phase is running so startup peer discovery cannot leave a multi-minute
	// semantic audit competing with the importer.
	pruneCatchupPollInterval = 250 * time.Millisecond
	// Keep catch-up pruning busy for most of the one-minute lifecycle interval.
	// Delete writes are independently capped at 32 MiB by Worker, so increasing
	// the block selection window raises throughput without recreating an
	// unbounded Pebble batch. At the live tip the iterator simply stops after the
	// handful of newly eligible blocks.
	defaultBatch                   = 25_000
	defaultPrunerMetricsNamespace  = "state/prune/"
	maxRetiredHistoryVerifyWorkers = 8
	coldPruneProgressLogInterval   = time.Minute
)

var errPruneDeferredForCatchup = errors.New("pruning: deferred for sync catch-up")

type ChainSource interface {
	DB() ethdb.KeyValueStore
	LatestSolidifiedBlockNum() int64
}

type syncRemainingSource interface {
	SyncRemainingBlocks() (uint64, bool)
}

type canonicalHashSource interface {
	CanonicalBlockHash(blockNum uint64) (common.Hash, bool)
}

type canonicalHashLookupSource interface {
	CanonicalBlockHashStrict(blockNum uint64) (common.Hash, bool, error)
}

type chainDBSource interface {
	ChainDB() *rawdb.ChainDB
}

type historyStagingSource interface {
	HistoryStagingManager() *rawdb.HistoryStagingManager
}

type historyRangePruneGuardSource interface {
	TryWithStateDomainChangePruneGuard(context.Context, uint64, uint64, common.Hash, func() error) (bool, error)
}

type historyRangeQueuedPruneGuardSource interface {
	WithStateDomainChangePruneGuard(context.Context, uint64, uint64, common.Hash, func() error) (bool, error)
}

type historyRangePruneGuardProbeSource interface {
	TryStateDomainChangePruneGuardReady(context.Context) (bool, error)
}

type PrunerConfig struct {
	Policy Policy

	Interval  time.Duration
	BatchSize int
	// SnapshotDir points at the snapshot manifest directory used by snap mode
	// to decide when hot StateDomainChanges are safely covered by snapshots.
	SnapshotDir string
	// ChainFreezerVerificationCache optionally shares the process-wide
	// chain-freezer and event-log verification cache with retired-file
	// preflight verification so event-log compaction retirements reuse
	// persisted proofs instead of re-decoding the full archive.
	ChainFreezerVerificationCache *snapshots.ChainFreezerVerificationCache

	// MaxSyncLag defers pruning while the node is still catching up and the
	// sync service can report more than this many blocks remaining. A zero
	// value disables the catch-up gate.
	MaxSyncLag uint64
	// DeferStateCodePruneWhileSyncing keeps immutable hot bytecode available
	// during historical sync instead of repeatedly scanning every CodeDomain
	// reference. Hot-history pruning still runs to bound the large changeset
	// backlog, and the sync-complete lifecycle wake resumes code reclamation.
	DeferStateCodePruneWhileSyncing bool
	// HistoryRangePrune opts into bounded ranges for already cold-covered history.
	HistoryRangePrune bool
	// HistoryRangeQueue allows bounded-chunk queued chain-lock guard attempts
	// per pass (up to the per-pass queued block cap). The caller must not own a
	// heavy-work lease while invoking a pass.
	HistoryRangeQueue bool
	// HistorySharedChunkGC retires empty v3 buckets independently of writer mode.
	HistorySharedChunkGC bool
	// MetricsNamespace prefixes production prune gauges. Tests may override it
	// to isolate process-global metric registrations.
	MetricsNamespace string
}

type PrunerStats struct {
	HistorySharedChunkGCEnabled        bool
	HistoryChunkGC                     HistorySharedChunkGCStats
	HistoryRangePruneEnabled           bool
	HistoryRangeQueueEnabled           bool
	HistoryDeletes                     rawdb.StateDomainChangeDeleteStats
	HistoryRangeFallbackBlocks         uint64
	HistoryRangeGuardDuration          time.Duration
	HistoryRangeGuardMaxDuration       time.Duration
	Passes                             uint64
	Errors                             uint64
	SkippedCatchup                     uint64
	CanceledCatchup                    uint64
	VerificationMemoryHits             uint64
	VerificationPersistentHits         uint64
	VerificationFull                   uint64
	VerificationTrusted                uint64
	VerificationCacheEntries           uint64
	VerificationActiveSegments         uint64
	VerificationActiveBytes            uint64
	VerificationChecksumInFlight       uint64
	VerificationChecksumStarted        uint64
	VerificationChecksumCompleted      uint64
	VerificationChecksumFailed         uint64
	VerificationChecksumCanceled       uint64
	VerificationChecksumBytesInFlight  uint64
	VerificationChecksumBytesStarted   uint64
	VerificationChecksumBytesCompleted uint64
	RetiredVerificationMemoryHits      uint64
	RetiredVerificationPersistentHits  uint64
	RetiredVerificationFull            uint64
	RetiredVerificationCanceled        uint64
	DeletedTxRanges                    uint64
	DeletedDomainChangeBlocks          uint64
	DeletedCommitmentCheckpoints       uint64
	DeletedStateCodeRows               uint64
	DeferredStateCodePrune             uint64
	LastSolidifiedBlock                uint64
	LastDomainChangeStartBlock         uint64
	LastDomainChangePrunedThrough      uint64
	LastDomainChangePrunedThroughTx    uint64
	LastPassDuration                   time.Duration
}

type Pruner struct {
	chain                     ChainSource
	cfg                       PrunerConfig
	metrics                   prunerMetrics
	coverageVerificationCache *snapshotCoverageVerificationCache
	chainFreezerCacheOnce     sync.Once
	chainFreezerCache         *snapshots.ChainFreezerVerificationCache
	historyChunkGC            historyChunkGCState

	quit     chan struct{}
	done     chan struct{}
	once     sync.Once
	startMu  sync.Mutex
	started  bool
	stopped  bool
	doneOnce sync.Once

	passes                            atomic.Uint64
	errors                            atomic.Uint64
	deletedTxRanges                   atomic.Uint64
	deletedDomainChangeBlocks         atomic.Uint64
	historyRangeRuns                  atomic.Uint64
	historyRangeRows                  atomic.Uint64
	historyRangeBytes                 atomic.Uint64
	historyPointRows                  atomic.Uint64
	historyPointBytes                 atomic.Uint64
	historyRangeFallbackBlocks        atomic.Uint64
	historyRangeGuardDuration         atomic.Int64
	historyRangeGuardMaxDuration      atomic.Int64
	deletedCommitmentCheckpoints      atomic.Uint64
	deletedStateCodeRows              atomic.Uint64
	deferredStateCodePrune            atomic.Uint64
	skippedCatchup                    atomic.Uint64
	canceledCatchup                   atomic.Uint64
	retiredVerificationMemoryHits     atomic.Uint64
	retiredVerificationPersistentHits atomic.Uint64
	retiredVerificationFull           atomic.Uint64
	retiredVerificationCanceled       atomic.Uint64
	lastSolidifiedBlock               atomic.Uint64
	lastDomainChangeStartBlock        atomic.Uint64
	lastDomainChangePrunedThrough     atomic.Uint64
	postingPruneBoundary              atomic.Pointer[PostingPruneBoundary]
	lastDomainChangePrunedThroughTx   atomic.Uint64
	lastPassDuration                  atomic.Int64
	lastColdPruneProgressLogAt        atomic.Int64
	coldPruneProgressSuppressed       atomic.Uint64

	coldManagerMu sync.Mutex
	coldManager   *snapshots.Manager
}

type prunerMetrics struct {
	historyChunkGC                     map[string]*metrics.Gauge
	historyRangeEnabled                *metrics.Gauge
	historyRangeQueueEnabled           *metrics.Gauge
	historyRangeRuns                   *metrics.Gauge
	historyRangeRows                   *metrics.Gauge
	historyRangeBytes                  *metrics.Gauge
	historyPointRows                   *metrics.Gauge
	historyPointBytes                  *metrics.Gauge
	historyRangeFallbackBlocks         *metrics.Gauge
	historyRangeGuardDuration          *metrics.Gauge
	historyRangeGuardMaxDuration       *metrics.Gauge
	passes                             *metrics.Gauge
	errors                             *metrics.Gauge
	skippedCatchup                     *metrics.Gauge
	canceledCatchup                    *metrics.Gauge
	verificationMemoryHits             *metrics.Gauge
	verificationPersistentHits         *metrics.Gauge
	verificationFull                   *metrics.Gauge
	verificationTrusted                *metrics.Gauge
	verificationCacheEntries           *metrics.Gauge
	verificationActiveSegments         *metrics.Gauge
	verificationActiveBytes            *metrics.Gauge
	verificationChecksumInFlight       *metrics.Gauge
	verificationChecksumStarted        *metrics.Gauge
	verificationChecksumCompleted      *metrics.Gauge
	verificationChecksumFailed         *metrics.Gauge
	verificationChecksumCanceled       *metrics.Gauge
	verificationChecksumBytesInFlight  *metrics.Gauge
	verificationChecksumBytesStarted   *metrics.Gauge
	verificationChecksumBytesCompleted *metrics.Gauge
	retiredVerificationMemoryHits      *metrics.Gauge
	retiredVerificationPersistentHits  *metrics.Gauge
	retiredVerificationFull            *metrics.Gauge
	retiredVerificationCanceled        *metrics.Gauge
	deletedTxRanges                    *metrics.Gauge
	deletedDomainChangeBlocks          *metrics.Gauge
	deletedCommitmentCheckpoints       *metrics.Gauge
	deletedStateCodeRows               *metrics.Gauge
	deferredStateCodePrune             *metrics.Gauge
	lastSolidifiedBlock                *metrics.Gauge
	lastDomainChangeStartBlock         *metrics.Gauge
	lastDomainChangePrunedThrough      *metrics.Gauge
	lastDomainChangePrunedThroughTx    *metrics.Gauge
	lastPassDuration                   *metrics.Gauge
}

func newPrunerMetrics(namespace string) prunerMetrics {
	namespace = normalizePrunerMetricNamespace(namespace)
	return prunerMetrics{
		historyChunkGC:                     newHistoryChunkGCMetrics(namespace),
		historyRangeEnabled:                metrics.GetOrRegisterGauge(namespace+"history/delete/range/enabled", nil),
		historyRangeQueueEnabled:           metrics.GetOrRegisterGauge(namespace+"history/delete/range/queue/enabled", nil),
		historyRangeFallbackBlocks:         metrics.GetOrRegisterGauge(namespace+"history/delete/range/fallback_blocks", nil),
		historyRangeGuardDuration:          metrics.GetOrRegisterGauge(namespace+"history/delete/range/work/total_ns", nil),
		historyRangeGuardMaxDuration:       metrics.GetOrRegisterGauge(namespace+"history/delete/range/work/max_ns", nil),
		historyRangeRuns:                   metrics.GetOrRegisterGauge(namespace+"history/delete/range/runs", nil),
		historyRangeRows:                   metrics.GetOrRegisterGauge(namespace+"history/delete/range/rows", nil),
		historyRangeBytes:                  metrics.GetOrRegisterGauge(namespace+"history/delete/range/logical_bytes", nil),
		historyPointRows:                   metrics.GetOrRegisterGauge(namespace+"history/delete/point/rows", nil),
		historyPointBytes:                  metrics.GetOrRegisterGauge(namespace+"history/delete/point/logical_bytes", nil),
		passes:                             metrics.GetOrRegisterGauge(namespace+"passes", nil),
		errors:                             metrics.GetOrRegisterGauge(namespace+"errors", nil),
		skippedCatchup:                     metrics.GetOrRegisterGauge(namespace+"skipped/catchup", nil),
		canceledCatchup:                    metrics.GetOrRegisterGauge(namespace+"verification/canceled/catchup", nil),
		verificationMemoryHits:             metrics.GetOrRegisterGauge(namespace+"verification/memory_hits", nil),
		verificationPersistentHits:         metrics.GetOrRegisterGauge(namespace+"verification/persisted_hits", nil),
		verificationFull:                   metrics.GetOrRegisterGauge(namespace+"verification/full", nil),
		verificationTrusted:                metrics.GetOrRegisterGauge(namespace+"verification/trusted", nil),
		verificationCacheEntries:           metrics.GetOrRegisterGauge(namespace+"verification/cache_entries", nil),
		verificationActiveSegments:         metrics.GetOrRegisterGauge(namespace+"verification/active_segments", nil),
		verificationActiveBytes:            metrics.GetOrRegisterGauge(namespace+"verification/active_bytes", nil),
		verificationChecksumInFlight:       metrics.GetOrRegisterGauge(namespace+"verification/checksum/inflight", nil),
		verificationChecksumStarted:        metrics.GetOrRegisterGauge(namespace+"verification/checksum/started", nil),
		verificationChecksumCompleted:      metrics.GetOrRegisterGauge(namespace+"verification/checksum/completed", nil),
		verificationChecksumFailed:         metrics.GetOrRegisterGauge(namespace+"verification/checksum/failed", nil),
		verificationChecksumCanceled:       metrics.GetOrRegisterGauge(namespace+"verification/checksum/canceled", nil),
		verificationChecksumBytesInFlight:  metrics.GetOrRegisterGauge(namespace+"verification/checksum/bytes/inflight", nil),
		verificationChecksumBytesStarted:   metrics.GetOrRegisterGauge(namespace+"verification/checksum/bytes/started", nil),
		verificationChecksumBytesCompleted: metrics.GetOrRegisterGauge(namespace+"verification/checksum/bytes/completed", nil),
		retiredVerificationMemoryHits:      metrics.GetOrRegisterGauge(namespace+"retired/verification/memory_hits", nil),
		retiredVerificationPersistentHits:  metrics.GetOrRegisterGauge(namespace+"retired/verification/persisted_hits", nil),
		retiredVerificationFull:            metrics.GetOrRegisterGauge(namespace+"retired/verification/full", nil),
		retiredVerificationCanceled:        metrics.GetOrRegisterGauge(namespace+"retired/verification/canceled/catchup", nil),
		deletedTxRanges:                    metrics.GetOrRegisterGauge(namespace+"deleted/tx_ranges", nil),
		deletedDomainChangeBlocks:          metrics.GetOrRegisterGauge(namespace+"deleted/domain_change_blocks", nil),
		deletedCommitmentCheckpoints:       metrics.GetOrRegisterGauge(namespace+"deleted/commitment_checkpoints", nil),
		deletedStateCodeRows:               metrics.GetOrRegisterGauge(namespace+"deleted/state_code_rows", nil),
		deferredStateCodePrune:             metrics.GetOrRegisterGauge(namespace+"state_code/deferred/catchup", nil),
		lastSolidifiedBlock:                metrics.GetOrRegisterGauge(namespace+"last/solidified_block", nil),
		lastDomainChangeStartBlock:         metrics.GetOrRegisterGauge(namespace+"last/domain_change/start_block", nil),
		lastDomainChangePrunedThrough:      metrics.GetOrRegisterGauge(namespace+"last/domain_change/pruned_through_block", nil),
		lastDomainChangePrunedThroughTx:    metrics.GetOrRegisterGauge(namespace+"last/domain_change/pruned_through_tx", nil),
		lastPassDuration:                   metrics.GetOrRegisterGauge(namespace+"lastpass/duration", nil),
	}
}

func normalizePrunerMetricNamespace(namespace string) string {
	if namespace == "" {
		namespace = defaultPrunerMetricsNamespace
	}
	if namespace[len(namespace)-1] != '/' {
		namespace += "/"
	}
	return namespace
}

func (m prunerMetrics) update(stats PrunerStats) {
	updateHistoryChunkGCMetrics(m.historyChunkGC, stats.HistorySharedChunkGCEnabled, stats.HistoryChunkGC)
	var enabled int64
	if stats.HistoryRangePruneEnabled {
		enabled = 1
	}
	m.historyRangeEnabled.Update(enabled)
	queued := int64(0)
	if stats.HistoryRangeQueueEnabled {
		queued = 1
	}
	m.historyRangeQueueEnabled.Update(queued)
	m.historyRangeRuns.Update(prunerUintGauge(stats.HistoryDeletes.RangeRuns))
	m.historyRangeRows.Update(prunerUintGauge(stats.HistoryDeletes.RangeRows))
	m.historyRangeBytes.Update(prunerUintGauge(stats.HistoryDeletes.RangeBytes))
	m.historyPointRows.Update(prunerUintGauge(stats.HistoryDeletes.PointRows))
	m.historyPointBytes.Update(prunerUintGauge(stats.HistoryDeletes.PointBytes))
	m.historyRangeFallbackBlocks.Update(prunerUintGauge(stats.HistoryRangeFallbackBlocks))
	m.historyRangeGuardDuration.Update(int64(stats.HistoryRangeGuardDuration))
	m.historyRangeGuardMaxDuration.Update(int64(stats.HistoryRangeGuardMaxDuration))
	m.passes.Update(prunerUintGauge(stats.Passes))
	m.errors.Update(prunerUintGauge(stats.Errors))
	m.skippedCatchup.Update(prunerUintGauge(stats.SkippedCatchup))
	m.canceledCatchup.Update(prunerUintGauge(stats.CanceledCatchup))
	m.retiredVerificationMemoryHits.Update(prunerUintGauge(stats.RetiredVerificationMemoryHits))
	m.retiredVerificationPersistentHits.Update(prunerUintGauge(stats.RetiredVerificationPersistentHits))
	m.retiredVerificationFull.Update(prunerUintGauge(stats.RetiredVerificationFull))
	m.retiredVerificationCanceled.Update(prunerUintGauge(stats.RetiredVerificationCanceled))
	m.deletedTxRanges.Update(prunerUintGauge(stats.DeletedTxRanges))
	m.deletedDomainChangeBlocks.Update(prunerUintGauge(stats.DeletedDomainChangeBlocks))
	m.deletedCommitmentCheckpoints.Update(prunerUintGauge(stats.DeletedCommitmentCheckpoints))
	m.deletedStateCodeRows.Update(prunerUintGauge(stats.DeletedStateCodeRows))
	m.deferredStateCodePrune.Update(prunerUintGauge(stats.DeferredStateCodePrune))
	m.lastSolidifiedBlock.Update(prunerUintGauge(stats.LastSolidifiedBlock))
	m.lastDomainChangeStartBlock.Update(prunerUintGauge(stats.LastDomainChangeStartBlock))
	m.lastDomainChangePrunedThrough.Update(prunerUintGauge(stats.LastDomainChangePrunedThrough))
	m.lastDomainChangePrunedThroughTx.Update(prunerUintGauge(stats.LastDomainChangePrunedThroughTx))
	m.lastPassDuration.Update(int64(stats.LastPassDuration))
}

// updateVerification is called directly by the verification cache at segment
// boundaries, so an in-flight startup checksum is observable before the first
// prune pass completes.
func (m prunerMetrics) updateVerification(stats snapshotCoverageVerificationCacheStats) {
	m.verificationMemoryHits.Update(prunerUintGauge(stats.MemoryHits))
	m.verificationPersistentHits.Update(prunerUintGauge(stats.PersistentHits))
	m.verificationFull.Update(prunerUintGauge(stats.FullVerified))
	m.verificationTrusted.Update(prunerUintGauge(stats.TrustedRecorded))
	m.verificationCacheEntries.Update(prunerUintGauge(stats.Entries))
	m.verificationActiveSegments.Update(prunerUintGauge(stats.ActiveEntries))
	m.verificationActiveBytes.Update(prunerUintGauge(stats.ActiveBytes))
	m.verificationChecksumInFlight.Update(prunerUintGauge(stats.ChecksumInFlight))
	m.verificationChecksumStarted.Update(prunerUintGauge(stats.ChecksumStarted))
	m.verificationChecksumCompleted.Update(prunerUintGauge(stats.ChecksumCompleted))
	m.verificationChecksumFailed.Update(prunerUintGauge(stats.ChecksumFailed))
	m.verificationChecksumCanceled.Update(prunerUintGauge(stats.ChecksumCanceled))
	m.verificationChecksumBytesInFlight.Update(prunerUintGauge(stats.ChecksumBytesInFlight))
	m.verificationChecksumBytesStarted.Update(prunerUintGauge(stats.ChecksumBytesStarted))
	m.verificationChecksumBytesCompleted.Update(prunerUintGauge(stats.ChecksumBytesCompleted))
}

func prunerUintGauge(value uint64) int64 {
	const maxInt64GaugeValue = uint64(1<<63 - 1)
	if value > maxInt64GaugeValue {
		return int64(maxInt64GaugeValue)
	}
	return int64(value)
}

func NewPruner(chain ChainSource, cfg PrunerConfig) *Pruner {
	if cfg.Interval <= 0 {
		cfg.Interval = defaultInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatch
	}
	if cfg.MetricsNamespace == "" {
		cfg.MetricsNamespace = defaultPrunerMetricsNamespace
	}
	pruner := &Pruner{
		chain:                     chain,
		cfg:                       cfg,
		metrics:                   newPrunerMetrics(cfg.MetricsNamespace),
		coverageVerificationCache: newSnapshotCoverageVerificationCache(cfg.SnapshotDir),
		quit:                      make(chan struct{}),
		done:                      make(chan struct{}),
	}
	pruner.coverageVerificationCache.setStatsObserver(pruner.metrics.updateVerification)
	if err := pruner.coverageVerificationCache.LoadError(); err != nil {
		log.Warn("Ignoring invalid domain snapshot verification cache", "err", err)
	}
	pruner.updateMetrics()
	return pruner
}

// PruneRetiredSnapshotFilesContext removes retired snapshot files through the
// same content-addressed active-history verification cache used by the online
// pruning lifecycle. Persistent hits are always re-authenticated by hashing
// the active history, inverted-index, and accessor files before deletion; a
// missing or invalid cache safely falls back to exhaustive semantic
// verification.
//
// This helper is intended for offline maintenance commands. It keeps those
// commands from repeating a record-by-record audit that the node has already
// completed and persisted, while preserving the destructive deletion gate.
func PruneRetiredSnapshotFilesContext(ctx context.Context, dir string) (*snapshots.PruneRetiredSegmentFilesResult, error) {
	pruner := NewPruner(nil, PrunerConfig{SnapshotDir: dir})
	return snapshots.PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, pruner.verifyActiveSnapshotManifest)
}

func (p *Pruner) closeDone() {
	p.doneOnce.Do(func() { close(p.done) })
}

func (p *Pruner) Start() error {
	if p == nil {
		return nil
	}
	p.startMu.Lock()
	if p.stopped {
		p.startMu.Unlock()
		p.closeDone()
		return errors.New("pruner: already stopped")
	}
	if p.started {
		p.startMu.Unlock()
		return nil
	}
	p.started = true
	p.startMu.Unlock()
	if p.chain == nil || p.chain.DB() == nil {
		p.closeDone()
		return nil
	}
	if err := p.cfg.Policy.Validate(); err != nil {
		p.closeDone()
		return err
	}
	if p.cfg.Policy.Mode == ModeArchive && p.cfg.Policy.HistoryWindow == 0 {
		p.closeDone()
		log.Info("Domain state pruner disabled", "mode", ModeArchive, "reason", "cold history policy not configured")
		return nil
	}
	go p.loop()
	log.Info("Domain state pruner started",
		"mode", p.cfg.Policy.Mode,
		"historyWindow", p.cfg.Policy.HistoryWindow,
		"reorgWindow", p.cfg.Policy.ReorgWindow,
		"interval", p.cfg.Interval,
		"batch", p.cfg.BatchSize,
		"snapshotDir", p.cfg.SnapshotDir,
		"maxSyncLag", p.cfg.MaxSyncLag,
		"deferStateCodePruneWhileSyncing", p.cfg.DeferStateCodePruneWhileSyncing)
	return nil
}

func (p *Pruner) Stop() error {
	if p == nil {
		return nil
	}
	p.startMu.Lock()
	wasStarted := p.started
	p.stopped = true
	p.startMu.Unlock()
	p.once.Do(func() { close(p.quit) })
	if !wasStarted {
		p.closeDone()
	}
	<-p.done
	p.coldManagerMu.Lock()
	mgr := p.coldManager
	p.coldManager = nil
	p.coldManagerMu.Unlock()
	if mgr != nil {
		_ = mgr.Close()
	}
	log.Info("Domain state pruner stopped",
		"passes", p.passes.Load(),
		"skippedCatchup", p.skippedCatchup.Load(),
		"txRanges", p.deletedTxRanges.Load(),
		"changeBlocks", p.deletedDomainChangeBlocks.Load(),
		"commitments", p.deletedCommitmentCheckpoints.Load(),
		"codeRows", p.deletedStateCodeRows.Load(),
		"deferredStateCodePrune", p.deferredStateCodePrune.Load())
	return nil
}

func (p *Pruner) Stats() PrunerStats {
	if p == nil {
		return PrunerStats{}
	}
	verification := p.coverageVerificationCache.Stats()
	return PrunerStats{
		HistorySharedChunkGCEnabled:  p.cfg.HistorySharedChunkGC,
		HistoryChunkGC:               p.historyChunkGC.stats(),
		HistoryRangePruneEnabled:     p.cfg.HistoryRangePrune,
		HistoryRangeQueueEnabled:     p.cfg.HistoryRangeQueue,
		HistoryRangeFallbackBlocks:   p.historyRangeFallbackBlocks.Load(),
		HistoryRangeGuardDuration:    time.Duration(p.historyRangeGuardDuration.Load()),
		HistoryRangeGuardMaxDuration: time.Duration(p.historyRangeGuardMaxDuration.Load()),
		HistoryDeletes: rawdb.StateDomainChangeDeleteStats{
			RangeRuns: p.historyRangeRuns.Load(), RangeRows: p.historyRangeRows.Load(),
			RangeBytes: p.historyRangeBytes.Load(), PointRows: p.historyPointRows.Load(), PointBytes: p.historyPointBytes.Load(),
		},
		Passes:                             p.passes.Load(),
		Errors:                             p.errors.Load(),
		DeletedTxRanges:                    p.deletedTxRanges.Load(),
		DeletedDomainChangeBlocks:          p.deletedDomainChangeBlocks.Load(),
		DeletedCommitmentCheckpoints:       p.deletedCommitmentCheckpoints.Load(),
		DeletedStateCodeRows:               p.deletedStateCodeRows.Load(),
		DeferredStateCodePrune:             p.deferredStateCodePrune.Load(),
		SkippedCatchup:                     p.skippedCatchup.Load(),
		CanceledCatchup:                    p.canceledCatchup.Load(),
		VerificationMemoryHits:             verification.MemoryHits,
		VerificationPersistentHits:         verification.PersistentHits,
		VerificationFull:                   verification.FullVerified,
		VerificationTrusted:                verification.TrustedRecorded,
		VerificationCacheEntries:           verification.Entries,
		VerificationActiveSegments:         verification.ActiveEntries,
		VerificationActiveBytes:            verification.ActiveBytes,
		VerificationChecksumInFlight:       verification.ChecksumInFlight,
		VerificationChecksumStarted:        verification.ChecksumStarted,
		VerificationChecksumCompleted:      verification.ChecksumCompleted,
		VerificationChecksumFailed:         verification.ChecksumFailed,
		VerificationChecksumCanceled:       verification.ChecksumCanceled,
		VerificationChecksumBytesInFlight:  verification.ChecksumBytesInFlight,
		VerificationChecksumBytesStarted:   verification.ChecksumBytesStarted,
		VerificationChecksumBytesCompleted: verification.ChecksumBytesCompleted,
		RetiredVerificationMemoryHits:      p.retiredVerificationMemoryHits.Load(),
		RetiredVerificationPersistentHits:  p.retiredVerificationPersistentHits.Load(),
		RetiredVerificationFull:            p.retiredVerificationFull.Load(),
		RetiredVerificationCanceled:        p.retiredVerificationCanceled.Load(),
		LastSolidifiedBlock:                p.lastSolidifiedBlock.Load(),
		LastDomainChangeStartBlock:         p.lastDomainChangeStartBlock.Load(),
		LastDomainChangePrunedThrough:      p.lastDomainChangePrunedThrough.Load(),
		LastDomainChangePrunedThroughTx:    p.lastDomainChangePrunedThroughTx.Load(),
		LastPassDuration:                   time.Duration(p.lastPassDuration.Load()),
	}
}

func (p *Pruner) updateMetrics() {
	if p == nil {
		return
	}
	p.metrics.update(p.Stats())
}

func (p *Pruner) loop() {
	defer p.closeDone()
	ticker := time.NewTicker(p.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if _, err := p.PrunePass(); err != nil {
				log.Warn("Domain state prune pass failed", "err", err)
			}
		case <-p.quit:
			return
		}
	}
}

func (p *Pruner) PrunePass() (stats Stats, err error) {
	return p.PrunePassContext(context.Background())
}

// RecordTrustedSnapshotSegments carries the local builder/compactor's narrow
// trust boundary into the immediately following hot-prune gate. Only exact
// state-domain history refs still active in the final production manifest are
// recorded. A restart re-hashes all three immutable objects before reusing the
// durable record; external or changed refs still require the full audit.
func (p *Pruner) RecordTrustedSnapshotSegments(refs []snapshots.SegmentRef) error {
	if p == nil || p.coverageVerificationCache == nil || p.cfg.SnapshotDir == "" || len(refs) == 0 {
		return nil
	}
	manifest, err := snapshots.LoadProductionManifestReadOnly(p.cfg.SnapshotDir)
	if err != nil {
		return err
	}
	companions := snapshots.NewHistoryCompanionView(manifest)
	active := activeTrustedSnapshotRefs(manifest.Segments, refs)
	for _, ref := range refs {
		if ref.NormalizedDataset() != snapshots.SegmentDatasetStateDomainChange || ref.Kind != snapshots.SegmentHistory {
			continue
		}
		if !active.contains(ref) {
			continue
		}
		key, err := snapshotHistoryVerificationKeyForView(p.cfg.SnapshotDir, manifest, ref, companions)
		if err != nil {
			return fmt.Errorf("pruning: record trusted state-domain history %q: %w", ref.Path, err)
		}
		if err := p.coverageVerificationCache.addTrusted(key); err != nil {
			return fmt.Errorf("pruning: persist trusted state-domain history %q: %w", ref.Path, err)
		}
	}
	return nil
}

// verifyActiveSnapshotManifest is the retired-file deletion gate. It scopes
// active-view authentication to the families actually present for deletion on
// disk (state-domain history, event-logs, and derived history routing) and,
// when retired ranges are completely covered by active compaction
// replacements, re-authenticates those overlapping replacements from disk
// instead of scanning unrelated multi-hundred-GiB archives. Unknown or other
// retired families retain the exhaustive VerifyLoadedManifestFiles gate.
func (p *Pruner) verifyActiveSnapshotManifest(ctx context.Context, dir string, manifest *snapshots.Manifest) error {
	if p == nil || p.coverageVerificationCache == nil {
		_, err := snapshots.VerifyLoadedManifestFiles(dir, manifest, snapshots.VerifyManifestOptions{Context: ctx})
		return err
	}
	companions := snapshots.NewHistoryCompanionView(manifest)
	active := make(map[snapshotHistoryVerificationKey]struct{})
	var activeMu sync.Mutex
	verifyHistory := func(ctx context.Context, dir string, manifest *snapshots.Manifest, ref snapshots.SegmentRef) error {
		key, route, err := p.coverageVerificationCache.verifyHistoryWithView(ctx, dir, manifest, ref, companions, true, "retired active-view gate")
		if err != nil {
			return err
		}
		activeMu.Lock()
		active[key] = struct{}{}
		activeMu.Unlock()
		switch route {
		case snapshotHistoryVerificationMemory:
			p.retiredVerificationMemoryHits.Add(1)
		case snapshotHistoryVerificationPersistent:
			p.retiredVerificationPersistentHits.Add(1)
		case snapshotHistoryVerificationFull:
			p.retiredVerificationFull.Add(1)
		}
		return nil
	}

	candidates := presentRetiredSegmentRefs(dir, manifest)
	retiredStateHistory, retiredEventLogs, retiredRouting, retiredCallTraces, hasOther := partitionRetiredSegmentRefs(candidates)
	var err error
	retainFullHistory := false
	if len(candidates) == 0 || hasOther {
		_, err = snapshots.VerifyLoadedManifestFiles(dir, manifest, snapshots.VerifyManifestOptions{
			Context:                    ctx,
			StateDomainHistoryVerifier: verifyHistory,
		})
		retainFullHistory = true
	} else {
		if len(retiredStateHistory) > 0 {
			activeHistories := make([]snapshots.SegmentRef, 0, len(manifest.Segments)/3)
			for _, ref := range manifest.Segments {
				if ref.NormalizedDataset() != snapshots.SegmentDatasetStateDomainChange || ref.Kind != snapshots.SegmentHistory {
					continue
				}
				activeHistories = append(activeHistories, ref)
			}
			scoped := snapshots.TxRangesCoverAll(retiredStateHistory, activeHistories)
			targetRefs := activeHistories
			if scoped {
				targetRefs = snapshots.FilterOverlappingRefs(activeHistories, retiredStateHistory)
			} else {
				retainFullHistory = true
			}
			workers := min(runtime.GOMAXPROCS(0), maxRetiredHistoryVerifyWorkers, len(targetRefs))
			if len(targetRefs) > 1 {
				log.Info("Verifying active snapshot histories",
					"operation", "retired active-view gate",
					"segments", len(targetRefs),
					"totalSegments", len(activeHistories),
					"scoped", scoped,
					"workers", workers)
			}
			err = verifySnapshotHistoryRefsConcurrently(ctx, targetRefs, workers, func(ctx context.Context, ref snapshots.SegmentRef) error {
				return verifyHistory(ctx, dir, manifest, ref)
			})
		}
		if err == nil && len(retiredEventLogs) > 0 {
			err = snapshots.VerifyActiveEventLogsForRetiredContext(ctx, dir, manifest, retiredEventLogs, p.eventLogVerificationCache())
		}
		if err == nil && len(retiredRouting) > 0 {
			err = snapshots.VerifyActiveHistoryRoutingForRetiredContext(ctx, dir, manifest, retiredRouting)
		}
		if err == nil && len(retiredCallTraces) > 0 {
			err = snapshots.VerifyActiveCallTracesForRetiredContext(ctx, dir, manifest, retiredCallTraces)
		}
	}
	if err == nil && retainFullHistory {
		err = p.coverageVerificationCache.retain(active)
	}
	p.updateMetrics()
	return err
}

func (p *Pruner) eventLogVerificationCache() *snapshots.ChainFreezerVerificationCache {
	if p == nil {
		return nil
	}
	if p.cfg.ChainFreezerVerificationCache != nil {
		return p.cfg.ChainFreezerVerificationCache
	}
	p.chainFreezerCacheOnce.Do(func() {
		if p.cfg.SnapshotDir != "" {
			p.chainFreezerCache = snapshots.NewChainFreezerVerificationCache(p.cfg.SnapshotDir)
		}
	})
	return p.chainFreezerCache
}

func presentRetiredSegmentRefs(dir string, manifest *snapshots.Manifest) []snapshots.SegmentRef {
	if manifest == nil || len(manifest.Retired) == 0 {
		return nil
	}
	activePaths := make(map[string]struct{}, len(manifest.Segments))
	for _, ref := range manifest.Segments {
		activePaths[ref.Path] = struct{}{}
	}
	seen := make(map[string]struct{}, len(manifest.Retired))
	var (
		present   []snapshots.SegmentRef
		nonActive []snapshots.SegmentRef
	)
	for _, ref := range manifest.Retired {
		if _, ok := activePaths[ref.Path]; ok {
			continue
		}
		if _, ok := seen[ref.Path]; ok {
			continue
		}
		seen[ref.Path] = struct{}{}
		nonActive = append(nonActive, ref)
		if dir != "" {
			if st, err := os.Lstat(filepath.Join(dir, ref.Path)); err == nil && !st.IsDir() {
				present = append(present, ref)
			}
		}
	}
	if len(present) > 0 {
		return present
	}
	return nonActive
}

func partitionRetiredSegmentRefs(refs []snapshots.SegmentRef) (stateHistory, eventLogs, routing, callTraces []snapshots.SegmentRef, hasOther bool) {
	for _, ref := range refs {
		switch ref.NormalizedDataset() {
		case snapshots.SegmentDatasetStateDomainChange:
			switch ref.Kind {
			case snapshots.SegmentHistory, snapshots.SegmentAccessor, snapshots.SegmentInverted:
				stateHistory = append(stateHistory, ref)
			case snapshots.SegmentSmallSystemHistoryRouting, snapshots.SegmentSystemHistoryRouting,
				snapshots.SegmentAccountHistoryRouting, snapshots.SegmentStorageHistoryRouting,
				snapshots.SegmentAuxiliaryKVHistoryRouting, snapshots.SegmentMetadataHistoryRouting:
				routing = append(routing, ref)
			default:
				hasOther = true
			}
		case snapshots.SegmentDatasetEventLog:
			switch ref.Kind {
			case snapshots.SegmentEventLog, snapshots.SegmentEventLogIndex:
				eventLogs = append(eventLogs, ref)
			default:
				hasOther = true
			}
		case snapshots.SegmentDatasetCallTraces:
			switch ref.Kind {
			case snapshots.SegmentCallTraceIndex, snapshots.SegmentCallTraceRouting:
				callTraces = append(callTraces, ref)
			default:
				hasOther = true
			}
		default:
			hasOther = true
		}
	}
	return stateHistory, eventLogs, routing, callTraces, hasOther
}

func verifySnapshotHistoryRefsConcurrently(ctx context.Context, refs []snapshots.SegmentRef, workers int, verify func(context.Context, snapshots.SegmentRef) error) error {
	if len(refs) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if verify == nil {
		return errors.New("pruning: nil state-history verifier")
	}
	workers = min(max(workers, 1), len(refs))
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan snapshots.SegmentRef)
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-workCtx.Done():
					return
				case ref, ok := <-jobs:
					if !ok {
						return
					}
					if err := verify(workCtx, ref); err != nil {
						errOnce.Do(func() {
							firstErr = err
							cancel()
						})
						return
					}
				}
			}
		}()
	}

send:
	for _, ref := range refs {
		select {
		case <-workCtx.Done():
			break send
		case jobs <- ref:
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (p *Pruner) recordRetiredVerificationCanceled() {
	if p == nil {
		return
	}
	p.retiredVerificationCanceled.Add(1)
	p.updateMetrics()
}

func updateAtomicMaxUint64(target *atomic.Uint64, candidate uint64) {
	if target == nil || candidate == 0 {
		return
	}
	for old := target.Load(); candidate > old; old = target.Load() {
		if target.CompareAndSwap(old, candidate) {
			return
		}
	}
}

func (p *Pruner) postingBoundaryReadyForSidecarDefer() bool {
	if p == nil {
		return true
	}
	if !(p.cfg.Policy.Mode == ModeArchive && p.cfg.Policy.HistoryWindow > 0) {
		return true
	}
	return p.cfg.SnapshotDir == "" || p.postingPruneBoundary.Load() != nil
}

// PrunePassContext runs one prune pass that can be interrupted while it is
// still in a read/plan phase. Lifecycle shutdown uses this path so a historical
// CodeDomain reference scan cannot hold process exit open for minutes.
func (p *Pruner) PrunePassContext(ctx context.Context) (stats Stats, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	defer func() {
		p.lastPassDuration.Store(time.Since(start).Nanoseconds())
		if err != nil && !(errors.Is(err, context.Canceled) && ctx.Err() != nil) {
			p.errors.Add(1)
		}
		p.updateMetrics()
	}()
	if p.cfg.HistoryRangeQueue && !p.cfg.HistoryRangePrune {
		return Stats{}, errors.New("pruning: history range queue requires range pruning")
	}
	solidified := p.chain.LatestSolidifiedBlockNum()
	if solidified < 0 {
		solidified = 0
	}
	if p.shouldSkipForCatchup() {
		p.skippedCatchup.Add(1)
		p.lastSolidifiedBlock.Store(uint64(solidified))
		return Stats{}, nil
	}
	workCtx, stopCatchupWatch := p.contextWithCatchupCancellation(ctx)
	defer stopCatchupWatch()
	pruneHead := uint64(solidified)
	pruneHead, pruneHeadHash, pruneHeadHasHash, err := p.pruneHeadWithVerifiedBoundary(pruneHead)
	if err != nil {
		return Stats{}, err
	}
	// The generic hot pruner also supports stores without a Finish row. Posting
	// reclamation and range deletion require a durable, hash-bound Finish before
	// granting work. Cold modes additionally require SnapshotDir.
	postingProofAvailable := false
	coldPolicy := p.cfg.Policy.Mode == ModeArchive
	if pruneHeadHasHash && (p.cfg.Policy.Mode != ModeArchive || p.cfg.Policy.HistoryWindow > 0) && (!coldPolicy || p.cfg.SnapshotDir != "") {
		finished, exists, verifyErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(p.chain.DB(), rawdb.StageFinish, p.canonicalBlockHash)
		postingProofAvailable = verifyErr == nil && exists && finished >= pruneHead
	}
	if pruneHead == 0 && !postingProofAvailable && (p.cfg.HistoryRangePrune || p.cfg.HistorySharedChunkGC) {
		// Before block 1 commits and writes StageFinish, genesis has no
		// prunable history; avoid emitting spurious startup guard errors.
		p.lastSolidifiedBlock.Store(uint64(solidified))
		return Stats{}, nil
	}
	var rangeGuard func(context.Context, uint64, func() error) (bool, error)
	var queuedRangeGuard func(context.Context, uint64, func() error) (bool, error)
	var rangeGuardProbe func(context.Context) (bool, error)
	if p.cfg.HistoryRangePrune || p.cfg.HistorySharedChunkGC {
		source, ok := p.chain.(historyRangePruneGuardSource)
		if !ok || !pruneHeadHasHash || !postingProofAvailable {
			return Stats{}, errors.New("pruning: history range pruning requires a live writer guard and durable canonical proof")
		}
		rangeGuard = func(ctx context.Context, through uint64, work func() error) (bool, error) {
			return source.TryWithStateDomainChangePruneGuard(ctx, through, pruneHead, pruneHeadHash, work)
		}
		if probe, ok := p.chain.(historyRangePruneGuardProbeSource); ok {
			rangeGuardProbe = probe.TryStateDomainChangePruneGuardReady
		}
		if p.cfg.HistoryRangeQueue {
			queued, ok := p.chain.(historyRangeQueuedPruneGuardSource)
			if !ok {
				return Stats{}, errors.New("pruning: history range queue requires a queued writer guard")
			}
			queuedRangeGuard = func(ctx context.Context, through uint64, work func() error) (bool, error) {
				return queued.WithStateDomainChangePruneGuard(ctx, through, pruneHead, pruneHeadHash, work)
			}
		}
	}
	var historyStaging *rawdb.HistoryStagingManager
	if source, ok := p.chain.(historyStagingSource); ok {
		historyStaging = source.HistoryStagingManager()
	}
	stats, err = Worker{
		DB:                      p.chain.DB(),
		HistoryStaging:          historyStaging,
		Policy:                  p.cfg.Policy,
		MaxBlocks:               p.cfg.BatchSize,
		SnapshotDir:             p.cfg.SnapshotDir,
		HistoryRangePrune:       p.cfg.HistoryRangePrune,
		HistoryRangeGuard:       rangeGuard,
		HistoryRangeQueuedGuard: queuedRangeGuard,
		HistorySharedChunkGC:    p.cfg.HistorySharedChunkGC,
		historyChunkGC:          &p.historyChunkGC,
		HistoryRangeGuardProbe:  rangeGuardProbe,
		ShouldDeferStateCodePrune: func() bool {
			return p.cfg.DeferStateCodePruneWhileSyncing && p.syncActive()
		},
		PruneHeadHash:               pruneHeadHash,
		PruneHeadHasHash:            pruneHeadHasHash,
		coverageVerificationCache:   p.coverageVerificationCache,
		coverageVerificationContext: workCtx,
		coverageVerificationDone:    stopCatchupWatch,
		coldManager:                 p.coldHistoryManager(),
	}.PruneToContext(ctx, pruneHead)
	stopCatchupWatch()
	if err != nil && errors.Is(err, context.Canceled) && errors.Is(context.Cause(workCtx), errPruneDeferredForCatchup) {
		p.skippedCatchup.Add(1)
		p.canceledCatchup.Add(1)
		p.lastSolidifiedBlock.Store(uint64(solidified))
		return Stats{}, nil
	}
	if err != nil {
		return Stats{}, err
	}
	p.passes.Add(1)
	p.deletedTxRanges.Add(uint64(stats.DeletedTxRanges))
	p.deletedDomainChangeBlocks.Add(uint64(stats.DeletedDomainChangeBlocks))
	p.historyRangeRuns.Add(stats.HistoryDeletes.RangeRuns)
	p.historyRangeRows.Add(stats.HistoryDeletes.RangeRows)
	p.historyRangeBytes.Add(stats.HistoryDeletes.RangeBytes)
	p.historyPointRows.Add(stats.HistoryDeletes.PointRows)
	p.historyPointBytes.Add(stats.HistoryDeletes.PointBytes)
	p.historyRangeFallbackBlocks.Add(stats.HistoryRangeFallbackBlocks)
	p.historyRangeGuardDuration.Add(int64(stats.HistoryRangeGuardDuration))
	for old := p.historyRangeGuardMaxDuration.Load(); int64(stats.HistoryRangeGuardMaxDuration) > old; old = p.historyRangeGuardMaxDuration.Load() {
		if p.historyRangeGuardMaxDuration.CompareAndSwap(old, int64(stats.HistoryRangeGuardMaxDuration)) {
			break
		}
	}
	p.deletedCommitmentCheckpoints.Add(uint64(stats.DeletedCommitmentCheckpoints))
	p.deletedStateCodeRows.Add(uint64(stats.DeletedStateCodeRows))
	if stats.StateCodePruneDeferred {
		p.deferredStateCodePrune.Add(1)
	}
	p.lastSolidifiedBlock.Store(uint64(solidified))
	if stats.DeletedDomainChangeBlocks > 0 {
		p.lastDomainChangeStartBlock.Store(stats.DomainChangeStartBlock)
		p.lastDomainChangePrunedThrough.Store(stats.DomainChangePrunedThrough)
		p.lastDomainChangePrunedThroughTx.Store(stats.DomainChangePrunedThroughTx)
		if postingProofAvailable && (stats.DomainChangePrunedThroughTx > 0 || (!coldPolicy && stats.DomainChangePrunedThrough > 0)) {
			p.postingPruneBoundary.Store(&PostingPruneBoundary{
				PrunedThrough: stats.DomainChangePrunedThrough,
				ProofHead:     pruneHead, ProofHash: pruneHeadHash,
			})
		}
	} else if postingProofAvailable && stats.VerifiedHotPrunedThrough > 0 && (stats.VerifiedHotPrunedThroughTx > 0 || !coldPolicy) {
		updateAtomicMaxUint64(&p.lastDomainChangePrunedThrough, stats.VerifiedHotPrunedThrough)
		updateAtomicMaxUint64(&p.lastDomainChangePrunedThroughTx, stats.VerifiedHotPrunedThroughTx)
		p.postingPruneBoundary.Store(&PostingPruneBoundary{
			PrunedThrough: stats.VerifiedHotPrunedThrough,
			ProofHead:     pruneHead, ProofHash: pruneHeadHash,
		})
	}
	if stats.DeletedTxRanges != 0 || stats.DeletedDomainChangeBlocks != 0 || stats.DeletedCommitmentCheckpoints != 0 || stats.DeletedStateCodeRows != 0 {
		elapsed := time.Since(start)
		ctx := prunePassLogContext(pruneHead, solidified, p.cfg.Policy, stats, elapsed)
		msg := "Pruned hot history"
		if stats.DeletedDomainChangeBlocks == 0 {
			msg = "Pruned domain state"
		}
		if info, suppressed := p.prunePassLogDecision(pruneHead, stats, time.Now()); info {
			if suppressed > 0 {
				ctx = append(ctx, "suppressed", suppressed)
			}
			log.Info(msg, ctx...)
		} else {
			log.Debug(msg, ctx...)
		}
	}
	return stats, nil
}

func (p *Pruner) prunePassLogDecision(pruneHead uint64, stats Stats, now time.Time) (info bool, suppressed uint64) {
	if p == nil {
		return true, 0
	}
	policy := p.cfg.Policy
	coldHistoryMode := policy.Mode == ModeArchive && policy.HistoryWindow > 0
	hasUncommonChanges := stats.DeletedCommitmentCheckpoints > 0 || stats.DeletedStateCodeRows > 0
	if !coldHistoryMode {
		hasUncommonChanges = hasUncommonChanges || stats.DeletedTxRanges > 0
	}
	caughtUp := pruneHead >= policy.HistoryWindow && stats.DomainChangePrunedThrough >= pruneHead-policy.HistoryWindow
	if !coldHistoryMode || hasUncommonChanges || caughtUp {
		p.lastColdPruneProgressLogAt.Store(now.UnixNano())
		return true, p.coldPruneProgressSuppressed.Swap(0)
	}

	// Cold snapshot catch-up can make a short prune commit every few seconds.
	// Preserve every committed cursor at Debug and sample Info once per minute;
	// uncommon side effects and the caught-up boundary are always Info.
	p.coldPruneProgressSuppressed.Add(1)
	last := p.lastColdPruneProgressLogAt.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < coldPruneProgressLogInterval {
		return false, 0
	}
	if !p.lastColdPruneProgressLogAt.CompareAndSwap(last, now.UnixNano()) {
		return false, 0
	}
	count := p.coldPruneProgressSuppressed.Swap(0)
	if count > 0 {
		count--
	}
	return true, count
}

func prunePassLogContext(pruneHead uint64, solidified int64, policy Policy, stats Stats, elapsed time.Duration) []any {
	ctx := make([]any, 0, 20)
	if stats.DeletedDomainChangeBlocks > 0 {
		ctx = append(ctx,
			"from", stats.DomainChangeStartBlock,
			"to", stats.DomainChangePrunedThrough,
			"blocks", stats.DeletedDomainChangeBlocks,
			"throughTx", stats.DomainChangePrunedThroughTx,
		)
	}
	if pruneHead >= policy.HistoryWindow {
		ctx = append(ctx, "target", pruneHead-policy.HistoryWindow)
	}
	if stats.DeletedDomainChangeBlocks > 0 {
		ctx = append(ctx, "blk/s", gtronlog.Rate(pruneRate(stats.DeletedDomainChangeBlocks, elapsed)))
	}
	if stats.DeletedTxRanges > 0 {
		ctx = append(ctx, "txRanges", stats.DeletedTxRanges)
	}
	if stats.DeletedCommitmentCheckpoints > 0 {
		ctx = append(ctx, "commitments", stats.DeletedCommitmentCheckpoints)
	}
	if stats.DeletedStateCodeRows > 0 {
		ctx = append(ctx, "codeRows", stats.DeletedStateCodeRows)
	}
	if stats.StateCodePruneDeferred {
		ctx = append(ctx, "stateCodePruneDeferred", true)
	}
	if solidified >= 0 && uint64(solidified) != pruneHead {
		ctx = append(ctx, "solidified", solidified)
	}
	ctx = append(ctx, "head", pruneHead, "elapsed", gtronlog.Duration(elapsed))
	return ctx
}

func pruneRate(items int, elapsed time.Duration) float64 {
	if items <= 0 || elapsed <= 0 {
		return 0
	}
	rate := float64(items) / elapsed.Seconds()
	return float64(int64(rate*100+0.5)) / 100
}

func (p *Pruner) pruneHeadWithVerifiedBoundary(pruneHead uint64) (uint64, common.Hash, bool, error) {
	row, ok, err := newRawDBStageProgressReader(p.chain.DB()).Read(rawdb.StageFinish)
	if err != nil || !ok {
		hash, hashOK, hashErr := p.canonicalBlockHash(pruneHead)
		if hashErr != nil {
			return 0, common.Hash{}, false, fmt.Errorf("pruning: prune head %d canonical hash lookup: %w", pruneHead, hashErr)
		}
		return pruneHead, hash, hashOK, err
	}
	if !row.HasBlockHash {
		return 0, common.Hash{}, false, fmt.Errorf("pruning: finish stage %d is not hash-bound", row.BlockNum)
	}
	hash, ok, err := p.canonicalBlockHash(row.BlockNum)
	if err != nil {
		return 0, common.Hash{}, false, fmt.Errorf("pruning: finish stage %d canonical hash lookup: %w", row.BlockNum, err)
	}
	if !ok {
		return 0, common.Hash{}, false, fmt.Errorf("pruning: finish stage %d has hash %x but canonical block is unavailable", row.BlockNum, row.BlockHash)
	}
	if hash != row.BlockHash {
		return 0, common.Hash{}, false, fmt.Errorf("pruning: finish stage %d hash %x does not match canonical hash %x", row.BlockNum, row.BlockHash, hash)
	}
	if row.BlockNum < pruneHead {
		return row.BlockNum, row.BlockHash, true, nil
	}
	if row.BlockNum == pruneHead {
		return pruneHead, row.BlockHash, true, nil
	}
	hash, ok, err = p.canonicalBlockHash(pruneHead)
	if err != nil {
		return 0, common.Hash{}, false, fmt.Errorf("pruning: prune head %d canonical hash lookup: %w", pruneHead, err)
	}
	if ok {
		return pruneHead, hash, true, nil
	}
	return pruneHead, common.Hash{}, false, nil
}

func (p *Pruner) canonicalBlockHash(blockNum uint64) (common.Hash, bool, error) {
	return canonicalBlockHashLookupFromChainSource(p.chain, blockNum)
}

func canonicalBlockHashFromChainSource(chain ChainSource, blockNum uint64) (common.Hash, bool) {
	hash, ok, _ := canonicalBlockHashLookupFromChainSource(chain, blockNum)
	return hash, ok
}

func canonicalBlockHashLookupFromChainSource(chain ChainSource, blockNum uint64) (common.Hash, bool, error) {
	if chain == nil {
		return common.Hash{}, false, nil
	}
	if source, ok := chain.(canonicalHashLookupSource); ok {
		return source.CanonicalBlockHashStrict(blockNum)
	}
	if source, ok := chain.(canonicalHashSource); ok {
		hash, ok := source.CanonicalBlockHash(blockNum)
		return hash, ok, nil
	}
	if source, ok := chain.(chainDBSource); ok {
		if db := source.ChainDB(); db != nil {
			return rawdb.ReadBlockHashByNumberStrict(db, blockNum)
		}
	}
	hash, ok, err := rawdb.ReadBlockHashByNumberStrict(chain.DB(), blockNum)
	if err != nil || !ok || hash == (common.Hash{}) {
		return hash, ok, err
	}
	return hash, true, nil
}

func (p *Pruner) shouldSkipForCatchup() bool {
	if p.cfg.MaxSyncLag == 0 {
		return false
	}
	source, ok := p.chain.(syncRemainingSource)
	if !ok {
		return false
	}
	remaining, ok := source.SyncRemainingBlocks()
	if !ok {
		return false
	}
	return remaining > p.cfg.MaxSyncLag
}

func (p *Pruner) syncActive() bool {
	if p == nil {
		return false
	}
	source, ok := p.chain.(syncRemainingSource)
	if !ok {
		return false
	}
	_, active := source.SyncRemainingBlocks()
	return active
}

type pruneCatchupCancellation struct {
	mu      sync.Mutex
	stopped bool
	stop    chan struct{}
	done    chan struct{}
	cancel  context.CancelCauseFunc
}

func (p *Pruner) contextWithCatchupCancellation(parent context.Context) (context.Context, func()) {
	if p == nil || p.cfg.MaxSyncLag == 0 {
		if parent == nil {
			parent = context.Background()
		}
		return parent, func() {}
	}
	if _, ok := p.chain.(syncRemainingSource); !ok {
		if parent == nil {
			parent = context.Background()
		}
		return parent, func() {}
	}
	return contextWithPruneCancellation(parent, p.shouldSkipForCatchup, errPruneDeferredForCatchup)
}

func (p *Pruner) contextWithSyncActiveCancellation(parent context.Context, cause error) (context.Context, func()) {
	if p == nil {
		if parent == nil {
			parent = context.Background()
		}
		return parent, func() {}
	}
	if _, ok := p.chain.(syncRemainingSource); !ok {
		if parent == nil {
			parent = context.Background()
		}
		return parent, func() {}
	}
	return contextWithPruneCancellation(parent, p.syncActive, cause)
}

func contextWithPruneCancellation(parent context.Context, shouldCancel func() bool, cause error) (context.Context, func()) {
	if parent == nil {
		parent = context.Background()
	}
	if shouldCancel == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancelCause(parent)
	watch := &pruneCatchupCancellation{
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		cancel: cancel,
	}
	go func() {
		defer close(watch.done)
		ticker := time.NewTicker(pruneCatchupPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if !shouldCancel() {
					continue
				}
				watch.mu.Lock()
				if !watch.stopped {
					watch.cancel(cause)
				}
				watch.mu.Unlock()
				return
			case <-watch.stop:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return ctx, func() {
		watch.mu.Lock()
		if !watch.stopped {
			watch.stopped = true
			close(watch.stop)
		}
		watch.mu.Unlock()
		<-watch.done
		cancel(nil)
	}
}

func (p *Pruner) coldHistoryManager() *snapshots.Manager {
	if p == nil || p.cfg.SnapshotDir == "" {
		return nil
	}
	p.coldManagerMu.Lock()
	defer p.coldManagerMu.Unlock()
	if p.coldManager != nil {
		return p.coldManager
	}
	mgr, err := snapshots.OpenManager(p.cfg.SnapshotDir)
	if err != nil {
		return nil
	}
	p.coldManager = mgr
	return mgr
}
