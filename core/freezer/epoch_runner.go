package freezer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
)

const (
	defaultEpochRunnerInterval                 = 5 * time.Second
	defaultEpochRunnerTxCompactInterval        = 5 * time.Second
	defaultEpochLaneMemoryBytes         uint64 = 512 << 20
	defaultEpochLaneCPUWorkers                 = 4
	defaultEpochLaneMinCPUWorkers              = 2
	defaultTxCompactLaneMemoryBytes     uint64 = 128 << 20
	defaultTxCompactLaneCPUWorkers             = 1
	defaultTxCompactLaneMinCPUWorkers          = 1
	defaultSyncTxCompactRunThreshold           = 32
	defaultIdleTxCompactRunThreshold           = 16
	defaultSyncTxCompactMaxRows         uint64 = 32_000_000
	defaultEpochRunnerMetricsNS                = "chain/freezer/epoch/"
)

// EpochRunnerConfig configures the greenfield two-lane EpochRunner
// (Tier-0 LaneChainEpoch + Tier-1 LaneColdCompaction).
//
// Zero-valued fields are populated by applyDefaults except Enabled and
// MarginBlocks (an explicit MarginBlocks: 0 freezes right up to the solidified
// line; production callers start from DefaultEpochRunnerConfig()).
type EpochRunnerConfig struct {
	Enabled bool

	// Interval is the safety poll cadence for epochLoop (default 5s;
	// NotifySolidified wakes epochLoop immediately when an epoch becomes ready).
	Interval time.Duration

	// TxCompactInterval is the fallback poll cadence for txCompactLoop
	// (default 5s; also woken immediately after each epoch freeze).
	TxCompactInterval time.Duration

	// MarginBlocks is the safety buffer below LatestSolidifiedBlockNum.
	// DefaultEpochRunnerConfig sets 128; applyDefaults preserves explicit 0.
	MarginBlocks uint64

	// SegmentBlocks is the Chain Epoch size (default 65,536).
	SegmentBlocks uint64

	// FrameBlocks is the Ancient V2 Zstd frame size (default 64).
	FrameBlocks uint32

	// TransactionIndexPrefixBits configures the .gtxi V4 prefix table (default 20).
	TransactionIndexPrefixBits uint32

	// BuildEventLogs enables single-pass EventLog V8+V3 construction inside
	// FinalizeChainEpoch (archive mode).
	BuildEventLogs bool

	// ExternalizeV2ReceiptLogs strips TransactionInfo.Log payloads from Ancient
	// V2 tx_infos after durable EventLog V8+V3 publication.
	ExternalizeV2ReceiptLogs bool

	// BlockExpiryWindow, when non-zero (full/minimal modes), discards historical
	// blocks older than (solidified - BlockExpiryWindow) using O(1)
	// DeleteFrozenBlockRangeO1 / ExpireV2Tail with ZERO StageTxLookup or
	// StageStateHistoryIndex guards while always preserving genesis block #0.
	BlockExpiryWindow uint64

	// Scheduler coordinates Tier-0 LaneChainEpoch (512 MiB, 4/2 CPU, 100% duty,
	// 0 cooldown) and Tier-1 LaneColdCompaction (128 MiB, 1/1 CPU, yielding).
	// May be nil in lightweight unit tests.
	Scheduler *maintenance.ResourceScheduler

	// Backpressure optionally receives NotifyProgress() after each finalized or
	// expired epoch so foreground bulk sync resumes in <1ms.
	Backpressure *maintenance.BackpressureController

	// EventLogPublisher builds and durably publishes EventLog V8+V3 epochs via
	// ManifestPublisher when BuildEventLogs or ExternalizeV2ReceiptLogs is set.
	EventLogPublisher EventLogPublisher

	// SyncActive optionally reports whether bulk sync is active. Used ONLY to
	// select bounded (<= 32M rows) vs unbounded tx-index compaction and to skip
	// manual compaction during sync — NEVER to disable fused tx-index V4 builds.
	SyncActive func() bool

	// VerifiedFinish optionally supplies a lock-free O(1) durable StageFinish
	// watermark for ChainEpochBacklog(). When nil, EpochRunner tracks the
	// watermark atomically via NotifyStageFinish and epochLoop refreshes.
	VerifiedFinish func() (uint64, bool)

	// Lane resource reservations (zero selects spec defaults).
	EpochMemoryBytes       uint64
	EpochCPUWorkers        int
	EpochMinCPUWorkers     int
	TxCompactMemoryBytes   uint64
	TxCompactCPUWorkers    int
	TxCompactMinCPUWorkers int

	// Tx-index compaction thresholds (zero selects spec defaults).
	SyncTxCompactRunThreshold int
	IdleTxCompactRunThreshold int
	SyncTxCompactMaxRows      uint64

	// MetricsNamespace prefixes EpochRunner gauges (default "chain/freezer/epoch/").
	MetricsNamespace string
}

// DefaultEpochRunnerConfig returns production defaults aligned with specs #8/#9.
func DefaultEpochRunnerConfig() EpochRunnerConfig {
	return EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   defaultEpochRunnerInterval,
		TxCompactInterval:          defaultEpochRunnerTxCompactInterval,
		MarginBlocks:               defaultMarginBlocks,
		SegmentBlocks:              defaultV2SegmentBlocks,
		FrameBlocks:                defaultV2FrameBlocks,
		TransactionIndexPrefixBits: defaultTxIndexPrefixBits,
		EpochMemoryBytes:           defaultEpochLaneMemoryBytes,
		EpochCPUWorkers:            defaultEpochLaneCPUWorkers,
		EpochMinCPUWorkers:         defaultEpochLaneMinCPUWorkers,
		TxCompactMemoryBytes:       defaultTxCompactLaneMemoryBytes,
		TxCompactCPUWorkers:        defaultTxCompactLaneCPUWorkers,
		TxCompactMinCPUWorkers:     defaultTxCompactLaneMinCPUWorkers,
		SyncTxCompactRunThreshold:  defaultSyncTxCompactRunThreshold,
		IdleTxCompactRunThreshold:  defaultIdleTxCompactRunThreshold,
		SyncTxCompactMaxRows:       defaultSyncTxCompactMaxRows,
		MetricsNamespace:           defaultEpochRunnerMetricsNS,
	}
}

func (c EpochRunnerConfig) applyDefaults() EpochRunnerConfig {
	if c.Interval <= 0 {
		c.Interval = defaultEpochRunnerInterval
	}
	if c.TxCompactInterval <= 0 {
		c.TxCompactInterval = defaultEpochRunnerTxCompactInterval
	}
	if c.SegmentBlocks == 0 {
		c.SegmentBlocks = defaultV2SegmentBlocks
	}
	if c.FrameBlocks == 0 {
		c.FrameBlocks = defaultV2FrameBlocks
	}
	if c.TransactionIndexPrefixBits == 0 {
		c.TransactionIndexPrefixBits = defaultTxIndexPrefixBits
	}
	if c.EpochMemoryBytes == 0 {
		c.EpochMemoryBytes = defaultEpochLaneMemoryBytes
	}
	if c.EpochCPUWorkers <= 0 {
		c.EpochCPUWorkers = defaultEpochLaneCPUWorkers
	}
	if c.EpochMinCPUWorkers <= 0 {
		c.EpochMinCPUWorkers = min(defaultEpochLaneMinCPUWorkers, c.EpochCPUWorkers)
	}
	if c.EpochMinCPUWorkers > c.EpochCPUWorkers {
		c.EpochMinCPUWorkers = c.EpochCPUWorkers
	}
	if c.TxCompactMemoryBytes == 0 {
		c.TxCompactMemoryBytes = defaultTxCompactLaneMemoryBytes
	}
	if c.TxCompactCPUWorkers <= 0 {
		c.TxCompactCPUWorkers = defaultTxCompactLaneCPUWorkers
	}
	if c.TxCompactMinCPUWorkers <= 0 {
		c.TxCompactMinCPUWorkers = min(defaultTxCompactLaneMinCPUWorkers, c.TxCompactCPUWorkers)
	}
	if c.TxCompactMinCPUWorkers > c.TxCompactCPUWorkers {
		c.TxCompactMinCPUWorkers = c.TxCompactCPUWorkers
	}
	if c.SyncTxCompactRunThreshold <= 0 {
		c.SyncTxCompactRunThreshold = defaultSyncTxCompactRunThreshold
	}
	if c.IdleTxCompactRunThreshold <= 0 {
		c.IdleTxCompactRunThreshold = defaultIdleTxCompactRunThreshold
	}
	if c.SyncTxCompactMaxRows == 0 {
		c.SyncTxCompactMaxRows = defaultSyncTxCompactMaxRows
	}
	if c.MetricsNamespace == "" {
		c.MetricsNamespace = defaultEpochRunnerMetricsNS
	}
	return c
}

// EpochRunnerStats is a lock-free point-in-time diagnostic snapshot of EpochRunner.
type EpochRunnerStats struct {
	V2Coverage                  uint64
	V2Tail                      uint64
	TransactionIndexCoverage    uint64
	TransactionIndexRunCount    int
	ReadyEpochs                 uint64
	UnfrozenBytes               uint64
	EpochsFrozen                uint64
	BlocksFrozen                uint64
	EventLogEpochsBuilt         uint64
	EventLogEpochsSkipped       uint64
	TxIndexRecoveries           uint64
	O1HotPrunes                 uint64
	EpochErrors                 uint64
	BlockExpiryTail             uint64
	BlockExpiryBlocksExpired    uint64
	BlockExpirySegmentsRemoved  uint64
	BlockExpiryDirectHotExpired uint64
	BlockExpiryErrors           uint64
	TxCompactMerges             uint64
	TxCompactRowsMerged         uint64
	TxCompactYields             uint64
	TxCompactErrors             uint64
}

type epochRunnerMetrics struct {
	v2Coverage          *metrics.Gauge
	readyEpochs         *metrics.Gauge
	unfrozenBytes       *metrics.Gauge
	epochsFrozen        *metrics.Gauge
	blocksFrozen        *metrics.Gauge
	eventLogEpochsBuilt *metrics.Gauge
	epochErrors         *metrics.Gauge
	blockExpiryTail     *metrics.Gauge
	blockExpiryExpired  *metrics.Gauge
	blockExpiryErrors   *metrics.Gauge
	txCompactMerges     *metrics.Gauge
	txCompactYields     *metrics.Gauge
	txCompactErrors     *metrics.Gauge
}

func newEpochRunnerMetrics(ns string) epochRunnerMetrics {
	ns = normalizeMetricNamespace(ns)
	return epochRunnerMetrics{
		v2Coverage:          metrics.GetOrRegisterGauge(ns+"v2_coverage", nil),
		readyEpochs:         metrics.GetOrRegisterGauge(ns+"ready_epochs", nil),
		unfrozenBytes:       metrics.GetOrRegisterGauge(ns+"unfrozen_bytes", nil),
		epochsFrozen:        metrics.GetOrRegisterGauge(ns+"epochs_frozen", nil),
		blocksFrozen:        metrics.GetOrRegisterGauge(ns+"blocks_frozen", nil),
		eventLogEpochsBuilt: metrics.GetOrRegisterGauge(ns+"event_log_epochs_built", nil),
		epochErrors:         metrics.GetOrRegisterGauge(ns+"errors", nil),
		blockExpiryTail:     metrics.GetOrRegisterGauge(ns+"block_expiry/tail", nil),
		blockExpiryExpired:  metrics.GetOrRegisterGauge(ns+"block_expiry/blocks_expired", nil),
		blockExpiryErrors:   metrics.GetOrRegisterGauge(ns+"block_expiry/errors", nil),
		txCompactMerges:     metrics.GetOrRegisterGauge(ns+"tx_compact/merges", nil),
		txCompactYields:     metrics.GetOrRegisterGauge(ns+"tx_compact/yields", nil),
		txCompactErrors:     metrics.GetOrRegisterGauge(ns+"tx_compact/errors", nil),
	}
}

func (m epochRunnerMetrics) update(s EpochRunnerStats) {
	m.v2Coverage.Update(uint64GaugeValue(s.V2Coverage))
	m.readyEpochs.Update(uint64GaugeValue(s.ReadyEpochs))
	m.unfrozenBytes.Update(uint64GaugeValue(s.UnfrozenBytes))
	m.epochsFrozen.Update(uint64GaugeValue(s.EpochsFrozen))
	m.blocksFrozen.Update(uint64GaugeValue(s.BlocksFrozen))
	m.eventLogEpochsBuilt.Update(uint64GaugeValue(s.EventLogEpochsBuilt))
	m.epochErrors.Update(uint64GaugeValue(s.EpochErrors))
	m.blockExpiryTail.Update(uint64GaugeValue(s.BlockExpiryTail))
	m.blockExpiryExpired.Update(uint64GaugeValue(s.BlockExpiryBlocksExpired))
	m.blockExpiryErrors.Update(uint64GaugeValue(s.BlockExpiryErrors))
	m.txCompactMerges.Update(uint64GaugeValue(s.TxCompactMerges))
	m.txCompactYields.Update(uint64GaugeValue(s.TxCompactYields))
	m.txCompactErrors.Update(uint64GaugeValue(s.TxCompactErrors))
}

// EpochRunner implements node.Lifecycle with TWO completely independent loops:
//   - epochLoop on Tier-0 maintenance.LaneChainEpoch (100% duty, 0 cooldown)
//   - txCompactLoop on Tier-1 maintenance.LaneColdCompaction (opportunistic,
//     yielding, off-lock against epochLoop).
//
// There is ZERO shared Runner.workMu, ZERO HeavyWorkGate, and ZERO 10-20%
// tx-index duty controller.
type EpochRunner struct {
	source  ChainEpochSource
	freezer EpochFreezerStore
	cfg     EpochRunnerConfig
	metrics epochRunnerMetrics

	ctx    context.Context
	cancel context.CancelFunc

	epochWake     chan struct{}
	txCompactWake chan struct{}

	lifecycleMu      sync.Mutex
	started, stopped bool
	pauseMu          sync.RWMutex
	wg               sync.WaitGroup

	// epochExecMu serializes explicit FinalizeNextEpochOnce callers with
	// epochLoop ONLY; txCompactLoop NEVER touches epochExecMu.
	epochExecMu sync.Mutex

	// Lock-free O(1) watermarks backing ChainEpochBacklog().
	v2CoverageAtomic atomic.Uint64
	cleanHotPruneCov atomic.Uint64
	solidifiedAtomic atomic.Uint64

	finishValidAtomic   atomic.Bool
	finishBlockAtomic   atomic.Uint64
	restoreBridgeTarget atomic.Uint64 // non-zero when an authorized bridge target is active

	// Counters (all lock-free atomics).
	epochsFrozen                atomic.Uint64
	blocksFrozen                atomic.Uint64
	eventLogEpochsBuilt         atomic.Uint64
	eventLogEpochsSkipped       atomic.Uint64
	txIndexRecoveries           atomic.Uint64
	o1HotPrunes                 atomic.Uint64
	epochErrors                 atomic.Uint64
	blockExpiryTail             atomic.Uint64
	blockExpiryBlocksExpired    atomic.Uint64
	blockExpirySegmentsRemoved  atomic.Uint64
	blockExpiryDirectHotExpired atomic.Uint64
	blockExpiryErrors           atomic.Uint64
	txCompactMerges             atomic.Uint64
	txCompactRowsMerged         atomic.Uint64
	txCompactYields             atomic.Uint64
	txCompactErrors             atomic.Uint64
}

// Compile-time assertion that *EpochRunner satisfies node.Lifecycle.
var _ interface {
	Start() error
	Stop() error
} = (*EpochRunner)(nil)

// NewEpochRunner constructs a two-lane EpochRunner. Returns nil when fz == nil
// (mirroring legacy New() so disabled freezers skip Lifecycle registration).
func NewEpochRunner(source ChainEpochSource, fz EpochFreezerStore, cfg EpochRunnerConfig) *EpochRunner {
	if fz == nil {
		return nil
	}
	cfg = cfg.applyDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	r := &EpochRunner{
		source:        source,
		freezer:       fz,
		cfg:           cfg,
		metrics:       newEpochRunnerMetrics(cfg.MetricsNamespace),
		ctx:           ctx,
		cancel:        cancel,
		epochWake:     make(chan struct{}, 1),
		txCompactWake: make(chan struct{}, 1),
	}
	_ = r.RefreshWatermarks()
	r.updateMetrics()
	return r
}

// Start implements node.Lifecycle by launching the two independent goroutines
// (epochLoop and txCompactLoop). Idempotent.
func (r *EpochRunner) Start() error {
	if r == nil {
		return nil
	}
	if !r.cfg.Enabled {
		log.Info("Chain epoch runner disabled")
		r.cancel()
		return nil
	}
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	if !r.started && !r.stopped {
		r.started = true
		r.wg.Add(2)
		go r.epochLoop()
		go r.txCompactLoop()
		log.Info("Chain epoch runner started",
			"interval", gtronlog.Duration(r.cfg.Interval),
			"margin", r.cfg.MarginBlocks,
			"segmentBlocks", r.cfg.SegmentBlocks,
			"buildEventLogs", r.cfg.BuildEventLogs,
			"externalizeLogs", r.cfg.ExternalizeV2ReceiptLogs,
			"blockExpiryWindow", r.cfg.BlockExpiryWindow)
	}
	return nil
}

// BeginStop signals cancellation without blocking for worker exit.
func (r *EpochRunner) BeginStop() {
	if r == nil {
		return
	}
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	r.stopped = true
	r.cancel()
}

// Stop implements node.Lifecycle. Cancels both loops and waits until both
// goroutines exit cleanly. Idempotent.
func (r *EpochRunner) Stop() error {
	if r == nil {
		return nil
	}
	r.BeginStop()
	r.wg.Wait()
	log.Info("Chain epoch runner stopped",
		"epochsFrozen", r.epochsFrozen.Load(),
		"blocksFrozen", r.blocksFrozen.Load(),
		"txCompactMerges", r.txCompactMerges.Load())
	return nil
}

// Pause drains both writer lanes and excludes new steps until resume.
// Refresh the cached admission watermarks before unblocking either lane.
func (r *EpochRunner) Pause() func() {
	if r == nil {
		return func() {}
	}
	r.pauseMu.Lock()
	return sync.OnceFunc(func() {
		defer r.pauseMu.Unlock()
		r.cleanHotPruneCov.Store(0)
		if err := r.RefreshWatermarks(); err != nil {
			r.solidifiedAtomic.Store(0)
			log.Warn("Cannot refresh epoch watermarks after rewind", "err", err)
		}
		r.wakeEpochLoop()
		r.wakeTxCompactLoop()
	})
}

// NotifySolidified records the latest solidified block height lock-free and
// wakes epochLoop immediately whenever a complete epoch or rolling expiry step
// becomes ready.
func (r *EpochRunner) NotifySolidified(solidified uint64) {
	if r == nil {
		return
	}
	if r.solidifiedAtomic.Swap(solidified) > solidified && r.finishBlockAtomic.Load() > solidified {
		r.finishValidAtomic.Store(false)
	}
	if !r.cfg.Enabled {
		return
	}
	if readyEpochs, _ := r.ChainEpochBacklog(); readyEpochs > 0 {
		r.wakeEpochLoop()
		return
	}
	if r.cfg.BlockExpiryWindow > 0 && solidified > r.cfg.BlockExpiryWindow {
		r.wakeEpochLoop()
	}
}

// NotifyStageFinish updates the lock-free verified StageFinish watermark and
// wakes epochLoop immediately if a complete epoch is now unblocked.
func (r *EpochRunner) NotifyStageFinish(blockNum uint64) {
	if r == nil {
		return
	}
	r.finishBlockAtomic.Store(blockNum)
	r.finishValidAtomic.Store(true)
	if r.cfg.Enabled {
		if readyEpochs, _ := r.ChainEpochBacklog(); readyEpochs > 0 {
			r.wakeEpochLoop()
		}
	}
}

// freezeCeilingFrom computes the inclusive freeze/expiry ceiling for a given
// solidified height using lock-free watermarks (solid - MarginBlocks clamped by
// the verified and persisted finish heights, when available).
func (r *EpochRunner) freezeCeilingFrom(solid uint64) (freezeTo uint64, hasFreezeCeiling bool) {
	if solid < r.cfg.MarginBlocks {
		return 0, false
	}
	freezeTo = solid - r.cfg.MarginBlocks

	if r.cfg.VerifiedFinish != nil {
		if fin, ok := r.cfg.VerifiedFinish(); ok {
			if fin < freezeTo {
				freezeTo = fin
			}
		}
	}
	if r.finishValidAtomic.Load() {
		if fin := r.finishBlockAtomic.Load(); fin < freezeTo {
			freezeTo = fin
		}
	}
	return freezeTo, true
}

// isDirectExpiryEpoch reports whether a non-bridge epoch ending at epEnd is
// already past the rolling BlockExpiryWindow and will be handled by O(1)
// direct hot expiry instead of V2 compression.
func (r *EpochRunner) isDirectExpiryEpoch(solid, epEnd uint64, isRestoreBridge bool) bool {
	return r.cfg.BlockExpiryWindow > 0 && !isRestoreBridge && solid > r.cfg.BlockExpiryWindow && epEnd <= solid-r.cfg.BlockExpiryWindow
}

// epochEligible is the single eligibility rule shared by ChainEpochBacklog and
// FinalizeNextEpochOnce. Standard V2 freeze requires all blocks in
// [epStart, epEnd) to be <= freezeTo (epEnd-1 <= freezeTo); O(1) direct hot
// expiry additionally requires the exclusive boundary block epEnd itself to be
// <= freezeTo so StageChainBlockExpiry anchors to a verified canonical block.
func (r *EpochRunner) epochEligible(solid, freezeTo uint64, hasFreezeCeiling bool, epStart, epEnd uint64, isRestoreBridge bool) (eligible bool, directExpiry bool) {
	if !hasFreezeCeiling || epEnd <= epStart {
		return false, false
	}
	if epEnd-1 > freezeTo {
		return false, false
	}
	if r.isDirectExpiryEpoch(solid, epEnd, isRestoreBridge) {
		return epEnd <= freezeTo, true
	}
	return true, false
}

// countReadyEpochs computes in O(1) the exact number of complete epochs above
// v2Cov currently eligible under epochEligible.
func (r *EpochRunner) countReadyEpochs(solid, freezeTo uint64, hasFreezeCeiling bool, v2Cov, bridgeEnd uint64) uint64 {
	seg := r.cfg.SegmentBlocks
	if !hasFreezeCeiling || seg == 0 {
		return 0
	}
	var ready uint64
	cur := v2Cov
	if cur%seg != 0 {
		if bridgeEnd <= cur || bridgeEnd%seg != 0 {
			return 0
		}
		if ok, _ := r.epochEligible(solid, freezeTo, true, cur, bridgeEnd, true); !ok {
			return 0
		}
		ready = 1
		cur = bridgeEnd
	}
	var maxFreezeEnd uint64
	if freezeTo == math.MaxUint64 {
		maxFreezeEnd = (math.MaxUint64 / seg) * seg
	} else {
		maxFreezeEnd = ((freezeTo + 1) / seg) * seg
	}
	if maxFreezeEnd <= cur {
		return ready
	}
	// Only the final aligned epoch ending at maxFreezeEnd can have
	// epEnd == freezeTo+1 > freezeTo while falling inside direct expiry.
	if ok, _ := r.epochEligible(solid, freezeTo, true, maxFreezeEnd-seg, maxFreezeEnd, false); !ok {
		maxFreezeEnd -= seg
	}
	if maxFreezeEnd > cur {
		ready += (maxFreezeEnd - cur) / seg
	}
	return ready
}

// ChainEpochBacklog returns the O(1), 100% lock-free count of COMPLETE ready
// SegmentBlocks epochs eligible to execute right now under
// (solidifiedAtomic, MarginBlocks, verifiedFinish, BlockExpiryWindow) above
// V2Coverage, together with the lock-free unfrozen chaindata byte count.
// Safe to wire directly into maintenance.BackpressureProbes.ChainEpochBacklog.
func (r *EpochRunner) ChainEpochBacklog() (readyEpochs, unfrozenBytes uint64) {
	if r == nil {
		return 0, 0
	}
	if r.source != nil {
		unfrozenBytes = r.source.UnfrozenChainBytes()
	}
	if !r.cfg.Enabled || r.cfg.SegmentBlocks == 0 {
		return 0, unfrozenBytes
	}
	solid := r.solidifiedAtomic.Load()
	freezeTo, hasFreezeCeiling := r.freezeCeilingFrom(solid)
	if !hasFreezeCeiling {
		return 0, unfrozenBytes
	}
	readyEpochs = r.countReadyEpochs(solid, freezeTo, true, r.v2CoverageAtomic.Load(), r.restoreBridgeTarget.Load())
	return readyEpochs, unfrozenBytes
}

// RefreshWatermarks refreshes V2Coverage, LatestSolidifiedBlockNum, verified
// StageFinish, and restore-bridge state into the lock-free atomics used by
// ChainEpochBacklog().
func (r *EpochRunner) RefreshWatermarks() error {
	if r == nil {
		return nil
	}
	var v2Cov uint64
	if r.freezer != nil {
		v2Cov = r.freezer.V2Coverage()
		r.v2CoverageAtomic.Store(v2Cov)
		r.blockExpiryTail.Store(r.freezer.V2Tail())
		if r.cleanHotPruneCov.Load() > v2Cov {
			r.cleanHotPruneCov.Store(0)
		}
	}
	if r.source != nil {
		// Both admission and execution use this same snapshot. Refresh from
		// the authoritative chain on every step, including regressions to zero.
		r.solidifiedAtomic.Store(uint64(max(0, r.source.LatestSolidifiedBlockNum())))
		if r.source.DB() != nil {
			fin, hasFin, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(
				r.source.DB(),
				rawdb.StageFinish,
				r.source.ReadBlockHashByNumberStrict,
			)
			if err != nil {
				return fmt.Errorf("freezer: verify %s stage: %w", rawdb.StageFinish, err)
			}
			if hasFin {
				r.finishBlockAtomic.Store(fin)
				r.finishValidAtomic.Store(true)
			} else {
				r.finishBlockAtomic.Store(0)
				r.finishValidAtomic.Store(false)
			}
			if r.cfg.SegmentBlocks > 0 && v2Cov > 0 && v2Cov%r.cfg.SegmentBlocks != 0 {
				if bridgeEnd, _, authorized, bErr := r.authorizedRestoreBridge(v2Cov); bErr == nil && authorized {
					r.restoreBridgeTarget.Store(bridgeEnd)
				} else {
					r.restoreBridgeTarget.Store(0)
				}
			} else {
				r.restoreBridgeTarget.Store(0)
			}
		}
	}
	return nil
}

// Snapshot returns a lock-free diagnostic snapshot of EpochRunner state.
func (r *EpochRunner) Snapshot() EpochRunnerStats {
	if r == nil {
		return EpochRunnerStats{}
	}
	readyEpochs, unfrozenBytes := r.ChainEpochBacklog()
	s := EpochRunnerStats{
		V2Coverage:                  r.v2CoverageAtomic.Load(),
		ReadyEpochs:                 readyEpochs,
		UnfrozenBytes:               unfrozenBytes,
		EpochsFrozen:                r.epochsFrozen.Load(),
		BlocksFrozen:                r.blocksFrozen.Load(),
		EventLogEpochsBuilt:         r.eventLogEpochsBuilt.Load(),
		EventLogEpochsSkipped:       r.eventLogEpochsSkipped.Load(),
		TxIndexRecoveries:           r.txIndexRecoveries.Load(),
		O1HotPrunes:                 r.o1HotPrunes.Load(),
		EpochErrors:                 r.epochErrors.Load(),
		BlockExpiryTail:             r.blockExpiryTail.Load(),
		BlockExpiryBlocksExpired:    r.blockExpiryBlocksExpired.Load(),
		BlockExpirySegmentsRemoved:  r.blockExpirySegmentsRemoved.Load(),
		BlockExpiryDirectHotExpired: r.blockExpiryDirectHotExpired.Load(),
		BlockExpiryErrors:           r.blockExpiryErrors.Load(),
		TxCompactMerges:             r.txCompactMerges.Load(),
		TxCompactRowsMerged:         r.txCompactRowsMerged.Load(),
		TxCompactYields:             r.txCompactYields.Load(),
		TxCompactErrors:             r.txCompactErrors.Load(),
	}
	if r.freezer != nil {
		s.V2Coverage = r.freezer.V2Coverage()
		s.V2Tail = r.freezer.V2Tail()
		s.TransactionIndexCoverage = r.freezer.TransactionIndexCoverage()
		s.TransactionIndexRunCount = r.freezer.TransactionIndexRunCount()
		if s.V2Tail > s.BlockExpiryTail {
			s.BlockExpiryTail = s.V2Tail
		}
	}
	return s
}

func (r *EpochRunner) updateMetrics() {
	if r == nil {
		return
	}
	readyEpochs, unfrozenBytes := r.ChainEpochBacklog()
	r.metrics.update(EpochRunnerStats{
		V2Coverage:               r.v2CoverageAtomic.Load(),
		ReadyEpochs:              readyEpochs,
		UnfrozenBytes:            unfrozenBytes,
		EpochsFrozen:             r.epochsFrozen.Load(),
		BlocksFrozen:             r.blocksFrozen.Load(),
		EventLogEpochsBuilt:      r.eventLogEpochsBuilt.Load(),
		EpochErrors:              r.epochErrors.Load(),
		BlockExpiryTail:          r.blockExpiryTail.Load(),
		BlockExpiryBlocksExpired: r.blockExpiryBlocksExpired.Load(),
		BlockExpiryErrors:        r.blockExpiryErrors.Load(),
		TxCompactMerges:          r.txCompactMerges.Load(),
		TxCompactYields:          r.txCompactYields.Load(),
		TxCompactErrors:          r.txCompactErrors.Load(),
	})
}

func (r *EpochRunner) wakeEpochLoop() {
	select {
	case r.epochWake <- struct{}{}:
	default:
	}
}

func (r *EpochRunner) wakeTxCompactLoop() {
	if r.cfg.BlockExpiryWindow > 0 {
		return
	}
	select {
	case r.txCompactWake <- struct{}{}:
	default:
	}
}

func (r *EpochRunner) epochLoop() {
	defer r.wg.Done()

	// Run an immediate startup pass so any crash leftovers or existing backlog
	// drain immediately without waiting for the safety ticker.
	r.drainReadyEpochs(r.ctx)

	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-r.ctx.Done():
			return
		default:
		}
		select {
		case <-r.ctx.Done():
			return
		case <-r.epochWake:
			r.drainReadyEpochs(r.ctx)
		case <-ticker.C:
			r.drainReadyEpochs(r.ctx)
		}
	}
}

func (r *EpochRunner) drainReadyEpochs(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		_, didWork, err := r.FinalizeNextEpochOnce(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, maintenance.ErrSchedulerClosed) {
				return
			}
			r.epochErrors.Add(1)
			r.updateMetrics()
			log.Warn("Chain epoch pass failed", "err", err)
			return
		}
		if !didWork {
			return
		}
	}
}

// FinalizeNextEpochOnce runs at most one Tier-0 Chain Epoch action:
//   - crash-recovery reconciliation (tx-index debt or lagging O(1) hot prune), OR
//   - retained ancient V2 rolling expiry (when BlockExpiryWindow > 0), OR
//   - O(1) direct hot block expiry (when BlockExpiryWindow > 0 and next epoch <= expireTarget), OR
//   - single-pass fused FinalizeChainEpoch (EventLog V8+V3 + Ancient V2 + fused tx-index V4 + O(1) hot prune).
//
// Acquires Tier-0 maintenance.LaneChainEpoch when Scheduler is attached (100%
// duty, 0 cooldown, never yields).
func (r *EpochRunner) FinalizeNextEpochOnce(ctx context.Context) (ChainEpochFinalizeResult, bool, error) {
	var zero ChainEpochFinalizeResult
	if r == nil || !r.cfg.Enabled || r.source == nil || r.source.DB() == nil || r.freezer == nil {
		return zero, false, nil
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}

	r.pauseMu.RLock()
	defer r.pauseMu.RUnlock()
	r.epochExecMu.Lock()
	defer r.epochExecMu.Unlock()

	if err := r.RefreshWatermarks(); err != nil {
		return zero, false, err
	}

	// Step 0: Reconcile any in-process unresolved V2 manifest/tail publication
	// (e.g. V2 manifest durable on disk while fused tx-index publication failed,
	// leaving live txCov == live V2Coverage with v2PublishPending == true)
	// strictly BEFORE comparing txCov < v2Cov so recovery never gets skipped.
	if r.freezer.HasUnresolvedV2Publication() {
		lease, err := r.acquireEpochLease(ctx)
		if err != nil {
			return zero, false, err
		}
		reconciled, recErr := func() (bool, error) {
			defer lease.Release()
			return r.freezer.ReconcileUnresolvedV2Publication(ctx)
		}()
		if recErr != nil {
			return zero, false, fmt.Errorf("freezer: reconcile unresolved V2 publication: %w", recErr)
		}
		if reconciled {
			r.v2CoverageAtomic.Store(r.freezer.V2Coverage())
			if tail := r.freezer.V2Tail(); tail > r.blockExpiryTail.Load() {
				r.blockExpiryTail.Store(tail)
			}
		}
	}

	v2Cov := r.freezer.V2Coverage()
	r.v2CoverageAtomic.Store(v2Cov)

	// Step 1: Crash recovery for prior V2 commit or V2 tail expiry that crashed
	// before tx-index manifest publication/tail advance.
	if pending, ok := r.freezer.(interface{ HasPendingV2ExpiryCleanup() bool }); ok && pending.HasPendingV2ExpiryCleanup() {
		if _, _, _, err := r.freezer.ExpireV2Tail(r.freezer.V2Tail()); err != nil {
			return zero, false, err
		}
	}
	if r.cfg.BlockExpiryWindow > 0 {
		if err := r.reconcileExpiryStage(); err != nil {
			return zero, false, err
		}
	}
	if txCov := r.freezer.TransactionIndexCoverage(); txCov < v2Cov {
		lease, err := r.acquireEpochLease(ctx)
		if err != nil {
			return zero, false, err
		}
		recErr := func() error {
			defer lease.Release()
			return reconcileFusedTxIndexCoverage(ctx, r.freezer, v2Cov, r.cfg.SegmentBlocks, r.cfg.TransactionIndexPrefixBits)
		}()
		if recErr != nil {
			return zero, false, fmt.Errorf("freezer: recover lagging tx-index [%d,%d): %w", txCov, v2Cov, recErr)
		}
		r.txIndexRecoveries.Add(1)
		r.wakeTxCompactLoop()
		r.updateMetrics()
		return ChainEpochFinalizeResult{
			StartBlock:       txCov,
			EndBlock:         v2Cov,
			V2SkippedCovered: true,
			TxIndexRecovered: true,
		}, true, nil
	}

	// Step 2: Crash recovery for prior V2 commit or AdvanceExpiredV2Range that
	// crashed before O(1) hot DeleteRange + stage updates completed.
	if v2Cov > 0 && r.cleanHotPruneCov.Load() < v2Cov {
		hi := v2Cov - 1
		fullyCovered := true
		if r.finishValidAtomic.Load() {
			if fin := r.finishBlockAtomic.Load(); fin < hi {
				hi = fin
				fullyCovered = false
			}
		}
		if r.cfg.VerifiedFinish != nil {
			if fin, ok := r.cfg.VerifiedFinish(); ok && fin < hi {
				hi = fin
				fullyCovered = false
			}
		}
		if hi >= 1 {
			handled, res, err := r.maybeFinishLaggingHotPrune(ctx, v2Cov, hi)
			if err != nil {
				return zero, false, err
			}
			if fullyCovered {
				r.cleanHotPruneCov.Store(v2Cov)
			}
			if handled {
				r.updateMetrics()
				return res, true, nil
			}
		}
	}

	solid := r.solidifiedAtomic.Load()
	freezeTo, hasFreezeCeiling := r.freezeCeilingFrom(solid)

	// Step 3: Rolling expiry of already-retained Ancient V2 segments when
	// BlockExpiryWindow > 0 (ZERO StageTxLookup / StageStateHistoryIndex guards).
	expireTarget := r.computeEpochBlockExpiryTarget(solid, freezeTo, hasFreezeCeiling)
	if r.cfg.BlockExpiryWindow > 0 && expireTarget > 0 {
		expiryLimit, err := r.snapshotExpiryLimit(expireTarget)
		if err != nil {
			return zero, false, err
		}
		if expirable := r.freezer.ExpirableV2Tail(expiryLimit); expirable > r.freezer.V2Tail() {
			expiredBlocks, removedSegs, err := r.expireRetainedV2Tail(ctx, expirable)
			if err != nil {
				r.blockExpiryErrors.Add(1)
				r.updateMetrics()
				return zero, false, err
			}
			if expiredBlocks > 0 || removedSegs > 0 {
				r.updateMetrics()
				return ChainEpochFinalizeResult{
					StartBlock: expirable - expiredBlocks,
					EndBlock:   expirable,
				}, true, nil
			}
		}
	}

	if !hasFreezeCeiling {
		return zero, false, nil
	}

	// Determine next complete epoch [nextStart, nextEnd).
	nextStart := v2Cov
	nextCount := r.cfg.SegmentBlocks
	frameBlocks := r.cfg.FrameBlocks
	allowRestoreBridge := false
	if nextStart%r.cfg.SegmentBlocks != 0 {
		bridgeEnd, bridgeFrame, authorized, err := r.authorizedRestoreBridge(nextStart)
		if err != nil {
			return zero, false, err
		}
		if !authorized {
			return zero, false, fmt.Errorf("freezer: V2 coverage %d is not aligned to segment size %d", nextStart, r.cfg.SegmentBlocks)
		}
		nextCount = bridgeEnd - nextStart
		frameBlocks = bridgeFrame
		allowRestoreBridge = true
	}
	if nextStart > math.MaxUint64-nextCount {
		return zero, false, nil
	}
	nextEnd := nextStart + nextCount
	eligible, directExpiry := r.epochEligible(solid, freezeTo, hasFreezeCeiling, nextStart, nextEnd, allowRestoreBridge)
	if !eligible {
		return zero, false, nil
	}

	// Step 4: O(1) direct hot block expiry when BlockExpiryWindow > 0 and the
	// entire next epoch [nextStart, nextEnd) (including exclusive boundary
	// block nextEnd) is eligible for direct expiry.
	if directExpiry {
		limit, err := r.snapshotExpiryLimit(nextEnd)
		if err != nil {
			return zero, false, err
		}
		// Keep freezing normally while a snapshot pins an older epoch.
		directExpiry = limit >= nextEnd && r.freezer.V2Tail() == nextStart
	}
	if directExpiry {
		res, didWork, err := r.expireDirectHotEpochO1(ctx, nextStart, nextEnd)
		if err != nil {
			r.blockExpiryErrors.Add(1)
			r.updateMetrics()
			return zero, false, err
		}
		r.updateMetrics()
		return res, didWork, nil
	}

	// Step 5: Fused 65k Chain Epoch Finalizer on Tier-0 LaneChainEpoch.
	lease, err := r.acquireEpochLease(ctx)
	if err != nil {
		return zero, false, err
	}
	defer lease.Release()

	res, err := FinalizeChainEpoch(ctx, ChainEpochFinalizeOptions{
		StartBlock:                 nextStart,
		Count:                      nextCount,
		FrameBlocks:                frameBlocks,
		Workers:                    lease.CPUWorkers(),
		TransactionIndexPrefixBits: r.cfg.TransactionIndexPrefixBits,
		BuildEventLogs:             r.cfg.BuildEventLogs,
		ExternalizeV2ReceiptLogs:   r.cfg.ExternalizeV2ReceiptLogs,
		AllowRestoreBridge:         allowRestoreBridge,
		SyncActive:                 r.cfg.SyncActive,
		EventLogPublisher:          r.cfg.EventLogPublisher,
		Source:                     r.source,
		Freezer:                    r.freezer,
		Backpressure:               r.cfg.Backpressure,
		OnCoverageAdvanced: func(newCov uint64) {
			r.v2CoverageAtomic.Store(newCov)
			if allowRestoreBridge {
				r.restoreBridgeTarget.Store(0)
			}
		},
	})
	if err != nil {
		return res, false, err
	}

	r.v2CoverageAtomic.Store(res.EndBlock)
	r.cleanHotPruneCov.Store(res.EndBlock)
	r.epochsFrozen.Add(1)
	r.blocksFrozen.Add(res.EndBlock - res.StartBlock)
	if res.EventLogPublished {
		r.eventLogEpochsBuilt.Add(1)
	}
	if res.EventLogSkippedCovered {
		r.eventLogEpochsSkipped.Add(1)
	}
	if res.TxIndexRecovered {
		r.txIndexRecoveries.Add(1)
	}
	if res.UsedO1RangeDelete {
		r.o1HotPrunes.Add(1)
	}
	r.updateMetrics()
	r.wakeTxCompactLoop()
	return res, true, nil
}

func (r *EpochRunner) acquireEpochLease(ctx context.Context) (*maintenance.ResourceLease, error) {
	return r.cfg.Scheduler.Acquire(ctx, maintenance.ResourceRequest{
		Lane:          maintenance.LaneChainEpoch,
		MemoryBytes:   r.cfg.EpochMemoryBytes,
		CPUWorkers:    r.cfg.EpochCPUWorkers,
		MinCPUWorkers: r.cfg.EpochMinCPUWorkers,
	})
}

func (r *EpochRunner) maybeFinishLaggingHotPrune(ctx context.Context, v2Cov, hi uint64) (bool, ChainEpochFinalizeResult, error) {
	var zero ChainEpochFinalizeResult
	db := r.source.DB()
	deleteLo := uint64(1)
	minStage, allStagesHaveHash, err := epochFreezerMinStage(db)
	if err != nil {
		return false, zero, err
	}
	stagesCurrent := allStagesHaveHash && minStage >= hi

	var (
		hasHot   bool
		firstHot uint64
	)
	if deleteLo <= hi {
		if foundBlk, found, err := rawdb.FirstHotFrozenBlockInRange(db, deleteLo, hi); err != nil {
			return false, zero, fmt.Errorf("freezer: inspect lagging hot blocks [%d,%d]: %w", deleteLo, hi, err)
		} else if found {
			hasHot = true
			firstHot = foundBlk
		}
		if srBlk, foundSR, err := firstHotStateRootBlockInRange(db, deleteLo, hi); err != nil {
			return false, zero, fmt.Errorf("freezer: inspect lagging hot state roots [%d,%d]: %w", deleteLo, hi, err)
		} else if foundSR {
			if !hasHot || srBlk < firstHot {
				firstHot = srBlk
			}
			hasHot = true
		}
	}
	boundaryHead, _, _, hasRestoreBridge, bridgeErr := rawdb.ReadAncientRestoreAlignmentBoundary(db)
	if bridgeErr != nil {
		return false, zero, fmt.Errorf("freezer: inspect restore alignment boundary during lagging hot prune: %w", bridgeErr)
	}
	deleteRestoreBridge := hasRestoreBridge && boundaryHead < v2Cov

	if !hasHot && stagesCurrent {
		if deleteRestoreBridge {
			if err := rawdb.DeleteAncientRestoreAlignmentBoundary(db); err != nil {
				return false, zero, fmt.Errorf("freezer: delete satisfied restore alignment boundary: %w", err)
			}
		}
		return false, zero, nil
	}

	// Narrow start bound to the actual lagging range so crash recovery at high
	// chain heights stays strictly O(lagging epoch), never scanning [1, 80M].
	pruneStart := deleteLo
	if allStagesHaveHash && minStage < hi && minStage+1 > pruneStart {
		pruneStart = minStage + 1
	}
	if hasHot && firstHot >= deleteLo && firstHot < pruneStart {
		pruneStart = firstHot
	}

	// Fail closed before deleting hot tib-* rows if ExternalizeV2ReceiptLogs is
	// enabled and retained V2 coverage in [pruneStart, hi] lacks durable EventLog
	// coverage in manifest.json.
	evLo := max(pruneStart, r.freezer.V2Tail(), uint64(1))
	if r.cfg.ExternalizeV2ReceiptLogs && evLo <= hi {
		if r.cfg.EventLogPublisher == nil {
			return false, zero, fmt.Errorf("freezer: refusing lagging hot prune for [%d,%d] without EventLogPublisher", evLo, hi)
		}
		covered, covErr := r.cfg.EventLogPublisher.ReceiptLogRangeCovered(evLo, hi)
		if covErr != nil {
			return false, zero, fmt.Errorf("freezer: verify event-log coverage [%d,%d] before lagging hot prune: %w", evLo, hi, covErr)
		}
		if !covered {
			return false, zero, fmt.Errorf("freezer: refusing lagging hot prune for [%d,%d] without durable event-log coverage", evLo, hi)
		}
	}

	lease, err := r.acquireEpochLease(ctx)
	if err != nil {
		return false, zero, err
	}
	defer lease.Release()

	if r.source != nil {
		r.source.OnEpochFrozen(v2Cov)
	}
	r.v2CoverageAtomic.Store(v2Cov)
	pruned, usedO1, allCanon, err := finishLaggingEpochHotPrune(ctx, r.source, r.freezer, pruneStart, hi, deleteRestoreBridge)
	if err != nil {
		return false, zero, err
	}
	if usedO1 {
		r.o1HotPrunes.Add(1)
	}
	if r.cfg.Backpressure != nil {
		r.cfg.Backpressure.NotifyProgress()
	}
	return true, ChainEpochFinalizeResult{
		StartBlock:         pruneStart,
		EndBlock:           v2Cov,
		V2SkippedCovered:   true,
		HotPruned:          pruned,
		UsedO1RangeDelete:  usedO1,
		AllCanonicalHashes: allCanon,
	}, nil
}

func epochFreezerMinStage(db ethdb.KeyValueStore) (minBlock uint64, allPresentWithHash bool, err error) {
	allPresentWithHash = true
	minBlock = math.MaxUint64
	for _, st := range []rawdb.StageID{
		rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
	} {
		row, ok, rErr := rawdb.ReadStageProgressRow(db, st)
		if rErr != nil {
			return 0, false, rErr
		}
		if !ok || !row.HasBlockHash {
			allPresentWithHash = false
			return 0, false, nil
		}
		if row.BlockNum < minBlock {
			minBlock = row.BlockNum
		}
	}
	if minBlock == math.MaxUint64 {
		return 0, false, nil
	}
	return minBlock, true, nil
}

func firstHotStateRootBlockInRange(db ethdb.Iteratee, lo, hi uint64) (uint64, bool, error) {
	if db == nil || lo > hi {
		return 0, false, nil
	}
	start, limit := rawdb.BlockStateRootRangeBounds(lo, hi)
	it := db.NewIterator(epochStateRootPrefix, start[len(epochStateRootPrefix):])
	defer it.Release()
	if !it.Next() {
		return 0, false, it.Error()
	}
	k := it.Key()
	if len(limit) > 0 && string(k) >= string(limit) {
		return 0, false, it.Error()
	}
	if len(k) < len(epochStateRootPrefix)+8 {
		return lo, true, it.Error()
	}
	return binary.BigEndian.Uint64(k[len(epochStateRootPrefix) : len(epochStateRootPrefix)+8]), true, it.Error()
}

// computeEpochBlockExpiryTarget computes the exclusive rolling block-expiry
// bound using ONLY solidified - BlockExpiryWindow clamped to freezeTo
// (already verified against StageFinish and VerifiedFinish) so
// StageChainBlockExpiry only ever targets a StageFinish-verified canonical
// block <= freezeTo. ZERO StageTxLookup or StageStateHistoryIndex guards!
func (r *EpochRunner) computeEpochBlockExpiryTarget(solid, freezeTo uint64, hasFreezeCeiling bool) uint64 {
	if !hasFreezeCeiling || r.cfg.BlockExpiryWindow == 0 || solid <= r.cfg.BlockExpiryWindow {
		return 0
	}
	target := solid - r.cfg.BlockExpiryWindow
	if freezeTo < target {
		target = freezeTo
	}
	return target
}

func isNotInAncientErr(err error) bool {
	return errors.Is(err, rawdb.ErrNotInAncient) || errors.Is(err, rawdbfreezer.ErrOutOfBounds)
}

func pinGenesisTransactions(batch ethdb.KeyValueWriter, block *coretypes.Block) error {
	for _, tx := range block.Transactions() {
		hashes, n := rawdb.TransactionIndexHashes(tx)
		for _, h := range hashes[:n] {
			if err := rawdb.WriteTransactionIndex(batch, h[:], 0); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *EpochRunner) ensureGenesisHotBeforeExpiry() error {
	db := r.source.DB()
	if existingHash, ok, err := rawdb.ReadHotGenesisBlockHash(db); err != nil {
		return fmt.Errorf("freezer: inspect hot genesis block before expiry: %w", err)
	} else if ok {
		batch := db.NewBatch()
		defer batch.Close()
		raw, found, err := rawdb.ReadBlockRawStrict(db, 0)
		if err != nil {
			return err
		}
		if !found {
			return errMissingBlock(0)
		}
		block, err := decodeDirectV2BlockBorrowed(0, raw)
		if err != nil {
			return err
		}
		if err := pinGenesisTransactions(batch, block); err != nil {
			return err
		}
		if err := rawdb.WriteBlockNumber(batch, existingHash, 0); err != nil {
			return fmt.Errorf("freezer: pin genesis block number: %w", err)
		}
		if hasTx, hErr := rawdb.HasHotTransactionInfos(db, 0); hErr != nil {
			return fmt.Errorf("freezer: inspect hot genesis tx infos: %w", hErr)
		} else if !hasTx && r.freezer != nil {
			if rawTx, aErr := r.freezer.Ancient(rawdbAncientTxInfos, 0); aErr == nil && len(rawTx) > 0 {
				if err := rawdb.WriteTransactionInfosRaw(batch, 0, rawTx); err != nil {
					return fmt.Errorf("freezer: pin genesis tx infos: %w", err)
				}
			} else if aErr != nil && !isNotInAncientErr(aErr) {
				return fmt.Errorf("freezer: read ancient genesis tx infos before expiry: %w", aErr)
			}
		}
		if hasRoot, rErr := rawdb.HasHotBlockStateRoot(db, existingHash); rErr != nil {
			return fmt.Errorf("freezer: inspect hot genesis state root: %w", rErr)
		} else if !hasRoot && r.freezer != nil {
			if rawRoot, aErr := r.freezer.Ancient(rawdbAncientStateRoots, 0); aErr == nil && len(rawRoot) == tcommon.HashLength {
				if err := rawdb.WriteBlockStateRoot(batch, existingHash, tcommon.BytesToHash(rawRoot)); err != nil {
					return fmt.Errorf("freezer: pin genesis state root: %w", err)
				}
			} else if aErr != nil && !isNotInAncientErr(aErr) {
				return fmt.Errorf("freezer: read ancient genesis state root before expiry: %w", aErr)
			}
		}
		if err := batch.Write(); err != nil {
			return fmt.Errorf("freezer: commit pinned genesis artifacts: %w", err)
		}
		return syncKVStore(db)
	}

	// Genesis not hot yet (e.g. upgraded datadir): restore block #0 from ancient
	// into hot Pebble before expiring segment 0.
	rawBlock, err := r.freezer.Ancient(rawdbAncientBlocks, 0)
	if err != nil {
		return fmt.Errorf("freezer: read ancient genesis block before expiry: %w", err)
	}
	genesisBlock, err := coretypes.UnmarshalBlock(rawBlock)
	if err != nil {
		return fmt.Errorf("freezer: decode ancient genesis block before expiry: %w", err)
	}
	if genesisBlock.Number() != 0 {
		return fmt.Errorf("freezer: ancient genesis row has block number %d", genesisBlock.Number())
	}
	genesisHash := genesisBlock.Hash()
	batch := db.NewBatch()
	defer batch.Close()
	if err := pinGenesisTransactions(batch, genesisBlock); err != nil {
		return err
	}
	if err := rawdb.WriteBlock(batch, genesisBlock); err != nil {
		return fmt.Errorf("freezer: pin genesis block hot: %w", err)
	}
	if rawTx, aErr := r.freezer.Ancient(rawdbAncientTxInfos, 0); aErr == nil && len(rawTx) > 0 {
		if err := rawdb.WriteTransactionInfosRaw(batch, 0, rawTx); err != nil {
			return fmt.Errorf("freezer: pin genesis tx infos hot: %w", err)
		}
	} else if aErr != nil && !isNotInAncientErr(aErr) {
		return fmt.Errorf("freezer: read ancient genesis tx infos before expiry: %w", aErr)
	}
	if rawRoot, aErr := r.freezer.Ancient(rawdbAncientStateRoots, 0); aErr == nil && len(rawRoot) == tcommon.HashLength {
		if err := rawdb.WriteBlockStateRoot(batch, genesisHash, tcommon.BytesToHash(rawRoot)); err != nil {
			return fmt.Errorf("freezer: pin genesis state root hot: %w", err)
		}
	} else if aErr != nil && !isNotInAncientErr(aErr) {
		return fmt.Errorf("freezer: read ancient genesis state root before expiry: %w", aErr)
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("freezer: commit pinned genesis hot: %w", err)
	}
	return syncKVStore(db)
}

// Stage hashes must remain verifiable at restart. A positive unexpired
// snapshot watermark pins the segment containing its canonical block.
func (r *EpochRunner) snapshotExpiryLimit(target uint64) (uint64, error) {
	for _, stage := range []rawdb.StageID{rawdb.StageSnapshotBuild, rawdb.StageSnapshotCallTraceBuild} {
		row, ok, err := rawdb.ReadStageProgressRow(r.source.DB(), stage)
		if err != nil {
			return 0, err
		}
		if ok && row.BlockNum > 0 && row.BlockNum >= r.freezer.V2Tail() {
			target = min(target, row.BlockNum)
		}
	}
	return target, nil
}

// The durable tail is the commit record. The stage is a completion cursor
// written only after idempotent derived cleanup is synced. A crash anywhere
// between the two resumes from the old stage, even without a new expiry.
func (r *EpochRunner) reconcileExpiryStage() error {
	tail := r.freezer.V2Tail()
	if tail == 0 {
		return nil
	}
	db := r.source.DB()
	old, _, err := rawdb.ReadStageProgress(db, rawdb.StageChainBlockExpiry)
	if err != nil || old >= tail {
		return err
	}
	h, ok, err := r.source.ReadBlockHashByNumberStrict(tail)
	if err != nil {
		return err
	}
	if !ok {
		return errMissingBlock(tail)
	}
	return r.finishExpiry(old, tail, h)
}

func (r *EpochRunner) finishExpiry(old, tail uint64, h tcommon.Hash) error {
	if tail <= old {
		return nil
	}
	if binary.BigEndian.Uint64(h[:8]) != tail {
		return fmt.Errorf("freezer: invalid expiry boundary hash for %d", tail)
	}
	db := r.source.DB()
	if err := deleteBlockScopedDerivedHotRows(db, max(old, 1), tail-1); err != nil {
		return err
	}
	if _, err := rawdb.DeleteHotSectionBloomsBefore(db, tail); err != nil {
		return err
	}
	if err := syncKVStore(db); err != nil {
		return err
	}
	return advanceEpochExpiryStage(db, tail, h, r.source.ReadBlockHashByNumberStrict)
}

func (r *EpochRunner) expireRetainedV2Tail(ctx context.Context, targetTail uint64) (uint64, int, error) {
	lease, err := r.acquireEpochLease(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer lease.Release()

	releaseExpiry, err := r.freezer.AcquireV2ExpiryLease()
	if err != nil {
		return 0, 0, err
	}
	defer releaseExpiry()

	limit, err := r.snapshotExpiryLimit(targetTail)
	if err != nil || limit < targetTail {
		return 0, 0, err
	}
	preflight, ok := r.freezer.(interface{ CanExpireV2Tail(uint64) error })
	if !ok {
		return 0, 0, errors.New("freezer: retained expiry requires V2 preflight")
	}
	if err := preflight.CanExpireV2Tail(targetTail); err != nil {
		return 0, 0, err
	}
	boundaryHash, ok, err := r.source.ReadBlockHashByNumberStrict(targetTail)
	if err != nil {
		return 0, 0, fmt.Errorf("freezer: read canonical boundary hash %d before retained expiry: %w", targetTail, err)
	}
	if !ok || boundaryHash == (tcommon.Hash{}) {
		return 0, 0, nil
	}
	if binary.BigEndian.Uint64(boundaryHash[:8]) != targetTail {
		return 0, 0, fmt.Errorf("freezer: invalid expiry boundary hash for %d", targetTail)
	}
	if r.freezer.V2Tail() == 0 {
		if err := r.ensureGenesisHotBeforeExpiry(); err != nil {
			return 0, 0, err
		}
	}
	oldTail, newTail, removedSegs, expireErr := r.freezer.ExpireV2Tail(targetTail)
	// Cleanup errors may follow the irreversible tail commit.
	if newTail > oldTail && newTail == targetTail && r.freezer.V2Tail() == newTail {
		err = r.finishExpiry(oldTail, newTail, boundaryHash)
	} else if newTail > oldTail {
		err = r.reconcileExpiryStage()
	}
	if err := errors.Join(expireErr, err); err != nil {
		return 0, 0, fmt.Errorf("freezer: expire retained V2 tail to %d: %w", targetTail, err)
	}
	expiredBlocks := uint64(0)
	if newTail > oldTail {
		expiredBlocks = newTail - oldTail
	}
	r.blockExpiryTail.Store(newTail)
	r.blockExpiryBlocksExpired.Add(expiredBlocks)
	r.blockExpirySegmentsRemoved.Add(uint64(removedSegs))
	if r.cfg.Backpressure != nil {
		r.cfg.Backpressure.NotifyProgress()
	}
	return expiredBlocks, removedSegs, nil
}

// expireDirectHotEpochO1 expires a complete unfrozen epoch [start, end) directly
// from hot chaindata/ using 4x O(1) DeleteRange (rawdb.DeleteFrozenBlockRangeO1)
// without V2 compression or tx-index building, always preserving genesis #0.
func (r *EpochRunner) expireDirectHotEpochO1(ctx context.Context, start, end uint64) (ChainEpochFinalizeResult, bool, error) {
	started := time.Now()
	res := ChainEpochFinalizeResult{
		StartBlock: start,
		EndBlock:   end,
	}
	lease, err := r.acquireEpochLease(ctx)
	if err != nil {
		return res, false, err
	}
	defer lease.Release()

	releaseExpiry, err := r.freezer.AcquireV2ExpiryLease()
	if err != nil {
		return res, false, err
	}
	defer releaseExpiry()

	if err := r.freezer.CanAdvanceExpiredV2Range(start, end); err != nil {
		return res, false, err
	}

	db := r.source.DB()
	boundaryHash, ok, err := r.source.ReadBlockHashByNumberStrict(end)
	if err != nil {
		return res, false, fmt.Errorf("freezer: read canonical boundary block %d before O(1) direct expiry: %w", end, err)
	}
	if !ok || boundaryHash == (tcommon.Hash{}) {
		return res, false, nil
	}
	if binary.BigEndian.Uint64(boundaryHash[:8]) != end {
		return res, false, fmt.Errorf("freezer: invalid expiry boundary hash for %d", end)
	}
	hi := end - 1
	if start == 0 {
		if err := r.ensureGenesisHotBeforeExpiry(); err != nil {
			return res, false, err
		}
	}
	deleteLo := max(start, uint64(1))
	// Scan once for measured bytes and validate every height before deleting
	// the hash-keyed ranges, including interior blocks.
	var lastExpiredHash tcommon.Hash
	view, err := openEpochSnapshotView(db)
	if err != nil {
		return res, false, err
	}
	defer view.close()
	bodies := newNumberedPrefixCursor(view.iteratee, epochBlockPrefix, start)
	defer bodies.release()
	infos := newNumberedPrefixCursor(view.iteratee, epochTxInfoPrefix, start)
	defer infos.release()
	for n := start; n < end; n++ {
		if err := ctx.Err(); err != nil {
			return res, false, err
		}
		body, ok, err := bodies.readExact(n)
		if err != nil {
			return res, false, err
		}
		if !ok {
			return res, false, errMissingBlock(n)
		}
		h, err := extractBlockHeaderHashStrict(ctx, n, body)
		if err != nil {
			return res, false, err
		}
		if binary.BigEndian.Uint64(h[:8]) != n {
			return res, false, fmt.Errorf("freezer: invalid height prefix for %d", n)
		}
		lastExpiredHash = h
		info, _, err := infos.readExact(n)
		if err != nil {
			return res, false, err
		}
		res.ReclaimedHotBytes += uint64(len(body)) + uint64(len(info)) + epochBlockMetadataOverheadB
	}
	// Drop the snapshot before publishing the tail or freeing hot data.
	infos.release()
	bodies.release()
	if err := view.close(); err != nil {
		return res, false, err
	}
	if err := syncKVStore(db); err != nil {
		return res, false, err
	}
	if err := r.freezer.AdvanceExpiredV2Range(start, end); err != nil {
		return res, false, fmt.Errorf("freezer: advance expired V2 range [%d,%d): %w", start, end, err)
	}
	r.v2CoverageAtomic.Store(end)
	if err := r.finishExpiry(start, end, boundaryHash); err != nil {
		return res, false, err
	}
	notifyEpochFrozen(r.source, end, res.ReclaimedHotBytes)

	// 4. Reclaim hot b-, tib-, bh-, bsr- via 4x O(1) DeleteRange (preserving #0).
	usedO1, pruned, err := pruneFrozenEpochHotRows(db, deleteLo, hi, lastExpiredHash, true, nil, nil, nil, false)
	if err != nil {
		return res, false, err
	}

	expired := end - start
	r.blockExpiryTail.Store(end)
	r.cleanHotPruneCov.Store(end)
	r.blockExpiryBlocksExpired.Add(expired)
	r.blockExpiryDirectHotExpired.Add(expired)
	if usedO1 {
		r.o1HotPrunes.Add(1)
	}
	if r.cfg.Backpressure != nil {
		r.cfg.Backpressure.NotifyProgress()
	}

	res.HotPruned = pruned
	res.UsedO1RangeDelete = usedO1
	res.AllCanonicalHashes = true
	res.Elapsed = time.Since(started)
	return res, true, nil
}

func advanceEpochExpiryStage(db ethdb.KeyValueStore, newTail uint64, boundaryHash tcommon.Hash, lookupHash func(uint64) (tcommon.Hash, bool, error)) error {
	cur, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageChainBlockExpiry)
	if err != nil {
		return err
	}
	if ok && cur.BlockNum > newTail {
		if !cur.HasBlockHash || cur.BlockHash == (tcommon.Hash{}) {
			return fmt.Errorf("freezer: existing %s stage %d ahead of %d lacks block hash", rawdb.StageChainBlockExpiry, cur.BlockNum, newTail)
		}
		if lookupHash != nil {
			got, found, hErr := lookupHash(cur.BlockNum)
			if hErr != nil {
				return fmt.Errorf("freezer: verify existing %s stage %d: %w", rawdb.StageChainBlockExpiry, cur.BlockNum, hErr)
			}
			// If cur.BlockNum was already expired (!found), trust the persisted
			// stage hash and sync rather than wedging expiry permanently when a
			// target is lowered (e.g. larger BlockExpiryWindow).
			if found && got != cur.BlockHash {
				return fmt.Errorf("freezer: existing %s stage %d hash %s does not match canonical hash %s",
					rawdb.StageChainBlockExpiry, cur.BlockNum, cur.BlockHash.Hex(), got.Hex())
			}
		}
		return syncKVStore(db)
	}
	if ok && cur.BlockNum == newTail && cur.HasBlockHash {
		if cur.BlockHash != boundaryHash {
			return fmt.Errorf("freezer: existing %s stage %d hash %s conflicts with boundary hash %s",
				rawdb.StageChainBlockExpiry, newTail, cur.BlockHash.Hex(), boundaryHash.Hex())
		}
		return syncKVStore(db)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, newTail, boundaryHash); err != nil {
		return err
	}
	return syncKVStore(db)
}

func (r *EpochRunner) authorizedRestoreBridge(start uint64) (bridgeEnd uint64, frameBlocks uint32, authorized bool, err error) {
	if r.cfg.SegmentBlocks == 0 || start == 0 || start%r.cfg.SegmentBlocks == 0 {
		return 0, 0, false, nil
	}
	boundaryHead, anchorBlock, anchorHash, ok, err := rawdb.ReadAncientRestoreAlignmentBoundary(r.source.DB())
	if err != nil || !ok || boundaryHead != start {
		return 0, 0, false, err
	}
	if anchorBlock != start && anchorBlock != start-1 {
		return 0, 0, false, nil
	}
	gotHash, hasHash, err := r.source.ReadBlockHashByNumberStrict(anchorBlock)
	if err != nil {
		return 0, 0, false, fmt.Errorf("freezer: verify restore alignment anchor %d: %w", anchorBlock, err)
	}
	if anchorBlock == start-1 {
		if hasHash && gotHash != anchorHash {
			return 0, 0, false, nil
		}
		raw, ok, err := r.source.ReadBlockRawStrict(start)
		if err != nil || !ok {
			return 0, 0, false, err
		}
		hdr, err := coretypes.UnmarshalBlockHeader(raw)
		if err != nil || hdr.Number() != start || hdr.ParentHash() != anchorHash {
			return 0, 0, false, err
		}
		gotHash, hasHash = hdr.ParentHash(), true
	}
	if !hasHash || gotHash != anchorHash {
		return 0, 0, false, nil
	}
	rem := start % r.cfg.SegmentBlocks
	count := r.cfg.SegmentBlocks - rem
	if count == 0 || count > math.MaxUint64-start {
		return 0, 0, false, nil
	}
	fb := gcdFrameBlocks(count, r.cfg.FrameBlocks)
	if err := rawdbfreezer.ValidateV2DirectSegmentDimensions(start, count, fb); err != nil {
		return 0, 0, false, err
	}
	return start + count, fb, true, nil
}

// txCompactLoop is the completely independent Tier-1 maintenance.LaneColdCompaction
// worker. It never acquires epochExecMu or v2BuildMu, uses TryAcquire so it
// never blocks Tier-0, and cooperatively yields between merges via lease.ShouldYield().
func (r *EpochRunner) txCompactLoop() {
	defer r.wg.Done()
	if r.cfg.BlockExpiryWindow > 0 {
		// Rolling expiry modes retain segment-aligned .gtxi runs for O(1) tail unlink.
		return
	}

	// Drain any pre-existing compaction backlog immediately on startup (opportunistic).
	r.drainTxCompactions(r.ctx)

	ticker := time.NewTicker(r.cfg.TxCompactInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.ctx.Done():
			return
		default:
		}
		select {
		case <-r.ctx.Done():
			return
		case <-r.txCompactWake:
			r.drainTxCompactions(r.ctx)
		case <-ticker.C:
			r.drainTxCompactions(r.ctx)
		}
	}
}

func (r *EpochRunner) txCompactPolicy() (needCompact bool, maxRows uint64) {
	if r.cfg.BlockExpiryWindow > 0 || r.freezer == nil {
		return false, 0
	}
	syncActive := r.cfg.SyncActive != nil && r.cfg.SyncActive()
	runCount := r.freezer.TransactionIndexRunCount()
	if syncActive {
		if runCount <= r.cfg.SyncTxCompactRunThreshold {
			return false, 0
		}
		maxRows = r.cfg.SyncTxCompactMaxRows
		return r.freezer.HasBoundedTransactionIndexCompaction(maxRows), maxRows
	}
	if runCount <= r.cfg.IdleTxCompactRunThreshold {
		return false, 0
	}
	return r.freezer.HasBoundedTransactionIndexCompaction(0), 0
}

func (r *EpochRunner) drainTxCompactions(ctx context.Context) {
	r.pauseMu.RLock()
	defer r.pauseMu.RUnlock()
	if need, _ := r.txCompactPolicy(); !need {
		return
	}
	lease, ok := r.tryAcquireTxCompactLease()
	if !ok {
		return
	}
	defer lease.Release()

	for {
		if ctx.Err() != nil {
			return
		}
		if err := lease.YieldIfNeeded(ctx); err != nil {
			if errors.Is(err, maintenance.ErrTier1Preempted) {
				r.txCompactYields.Add(1)
				r.updateMetrics()
			}
			return
		}
		if lease.ShouldYield() {
			r.txCompactYields.Add(1)
			r.updateMetrics()
			return
		}
		need, maxRows := r.txCompactPolicy()
		if !need {
			return
		}
		stats, err := r.executeOneTxCompact(ctx, maxRows)
		if err != nil {
			if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				r.txCompactErrors.Add(1)
				r.updateMetrics()
				log.Warn("Off-lock tx-index compaction failed", "err", err)
			}
			return
		}
		if stats.Merged {
			r.txCompactMerges.Add(1)
			r.txCompactRowsMerged.Add(stats.Rows)
			r.updateMetrics()
		}
		if !stats.Merged && stats.CleanedFiles == 0 {
			return
		}
	}
}

// CompactTxIndexOnce performs at most one opportunistic Tier-1 off-lock
// transaction-index compaction pass.
func (r *EpochRunner) CompactTxIndexOnce(ctx context.Context) (rawdbfreezer.TransactionIndexCompactStats, bool, error) {
	var zero rawdbfreezer.TransactionIndexCompactStats
	if r == nil || !r.cfg.Enabled || r.freezer == nil || r.cfg.BlockExpiryWindow > 0 {
		return zero, false, nil
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	r.pauseMu.RLock()
	defer r.pauseMu.RUnlock()
	need, maxRows := r.txCompactPolicy()
	if !need {
		return zero, false, nil
	}
	lease, ok := r.tryAcquireTxCompactLease()
	if !ok {
		return zero, false, nil
	}
	defer lease.Release()

	if err := lease.YieldIfNeeded(ctx); err != nil {
		if errors.Is(err, maintenance.ErrTier1Preempted) {
			r.txCompactYields.Add(1)
			r.updateMetrics()
			return zero, false, nil
		}
		return zero, false, err
	}
	if lease.ShouldYield() {
		r.txCompactYields.Add(1)
		r.updateMetrics()
		return zero, false, nil
	}
	stats, err := r.executeOneTxCompact(ctx, maxRows)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			r.txCompactErrors.Add(1)
			r.updateMetrics()
		}
		return stats, false, err
	}
	if stats.Merged {
		r.txCompactMerges.Add(1)
		r.txCompactRowsMerged.Add(stats.Rows)
		r.updateMetrics()
	}
	return stats, stats.Merged || stats.CleanedFiles > 0, nil
}

func (r *EpochRunner) tryAcquireTxCompactLease() (*maintenance.ResourceLease, bool) {
	return r.cfg.Scheduler.TryAcquire(maintenance.ResourceRequest{
		Lane:          maintenance.LaneColdCompaction,
		MemoryBytes:   r.cfg.TxCompactMemoryBytes,
		CPUWorkers:    r.cfg.TxCompactCPUWorkers,
		MinCPUWorkers: r.cfg.TxCompactMinCPUWorkers,
	})
}

func (r *EpochRunner) executeOneTxCompact(ctx context.Context, maxRows uint64) (rawdbfreezer.TransactionIndexCompactStats, error) {
	if maxRows > 0 {
		return r.freezer.CompactTransactionIndexBoundedWithStatsContext(ctx, maxRows)
	}
	return r.freezer.CompactTransactionIndexTailWithStatsContext(ctx)
}
