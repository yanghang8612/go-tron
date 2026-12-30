package maintenance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
)

const (
	// State History Journal default hysteresis caps (aligned with #6/#9/#11):
	// Early mainnet 16k-block extents are 15-30 MiB, so step count uses 16/8
	// alongside the 8 GiB / 4 GiB sealed-byte cap.
	DefaultBackpressureStateJournalHighBytes uint64 = 8 << 30
	DefaultBackpressureStateJournalLowBytes  uint64 = 4 << 30
	DefaultBackpressureStateJournalHighSteps uint64 = 16
	DefaultBackpressureStateJournalLowSteps  uint64 = 8

	// CallTraces Journal default hysteresis caps (complete 65,536-block epochs only).
	DefaultBackpressureCallTraceHighEpochs uint64 = 3
	DefaultBackpressureCallTraceLowEpochs  uint64 = 1
	DefaultBackpressureCallTraceHighBytes  uint64 = 4 << 30
	DefaultBackpressureCallTraceLowBytes   uint64 = 2 << 30

	// Chain Epoch Finalizer default hysteresis caps (complete 65,536-block epochs
	// <= min(solidified-margin, StageFinish) only; bounds UnfrozenTxIndex <= 400 MiB
	// and hot b-/tib- <= 5 GiB).
	DefaultBackpressureChainEpochHighEpochs uint64 = 2
	DefaultBackpressureChainEpochLowEpochs  uint64 = 1
	DefaultBackpressureChainEpochHighBytes  uint64 = 6 << 30
	DefaultBackpressureChainEpochLowBytes   uint64 = 3 << 30

	// Auto disk-space floor bounds when DiskAvailBytes is wired and explicit
	// MinFreeHighBytes / MinFreeLowBytes are omitted.
	defaultMinFreeFloorHighBytes uint64 = 2 << 30
	defaultMinFreeFloorLowBytes  uint64 = 4 << 30

	// Fallback poll cadence in WaitUntilReady for Pebble L0/memtable recovery
	// and disk-space refresh when no explicit NotifyProgress arrives.
	DefaultBackpressurePollInterval = 500 * time.Millisecond

	defaultBackpressureMetricsNamespace = "sync/backpressure/"
)

// BackpressureReason is a stable bitmask describing which drainable backlog
// dimensions are currently latched.
type BackpressureReason uint32

const (
	BackpressureNone             BackpressureReason = 0
	BackpressureStateJournal     BackpressureReason = 1 << iota // sealed state journal bytes or steps
	BackpressureCallTraceJournal                                // complete sealed 65k calltrace epochs or bytes
	BackpressureChainEpoch                                      // complete unfrozen 65k chain epochs or bytes
	BackpressureChainDataPebble                                 // chaindata/ Pebble write stall, L0, or memtable
	BackpressureDiskSpace                                       // output volume free space below safety floor
)

// String formats all active reason bits as a comma-separated list.
func (r BackpressureReason) String() string {
	if r == BackpressureNone {
		return "none"
	}
	var parts []string
	if r&BackpressureStateJournal != 0 {
		parts = append(parts, "state-journal")
	}
	if r&BackpressureCallTraceJournal != 0 {
		parts = append(parts, "calltrace-journal")
	}
	if r&BackpressureChainEpoch != 0 {
		parts = append(parts, "chain-epoch")
	}
	if r&BackpressureChainDataPebble != 0 {
		parts = append(parts, "chaindata-pebble")
	}
	if r&BackpressureDiskSpace != 0 {
		parts = append(parts, "disk-space")
	}
	return strings.Join(parts, ",")
}

// BackpressureProbes supplies O(1), lock-free atomic watermarks for the closed-
// loop backpressure controller. Every probe MUST count ONLY drainable units
// already <= durableStageFinish so holding foreground import can never deadlock.
type BackpressureProbes struct {
	// StateJournalBacklog returns bytes and count of SEALED uncoldified state
	// journal extents <= durableStageFinish (excludes the active unsealed extent).
	StateJournalBacklog func() (drainableBytes uint64, readySteps uint64)

	// CallTraceJournalBacklog returns bytes and count of COMPLETE SEALED
	// 65,536-block calltrace epochs <= durableStageFinish.
	CallTraceJournalBacklog func() (drainableBytes uint64, readyEpochs uint64)

	// ChainEpochBacklog returns count of COMPLETE 65,536-block segments ready
	// in chaindata/ (<= min(solidified-margin, StageFinish)) and unfrozen bytes.
	ChainEpochBacklog func() (readyEpochs uint64, unfrozenBytes uint64)

	// ChainDataPressure returns engine pressure exclusively for chaindata/ Pebble
	// (never merged with a history Pebble store).
	ChainDataPressure func() StoragePressure

	// DiskAvailBytes optionally returns available and total bytes on the output
	// volume. Returning ok=false skips disk-space latching.
	DiskAvailBytes func() (avail uint64, total uint64, ok bool)
}

// BackpressureConfig configures hysteresis thresholds and probes for a
// BackpressureController.
type BackpressureConfig struct {
	Enabled bool

	StateJournalHighBytes uint64
	StateJournalLowBytes  uint64
	StateJournalHighSteps uint64
	StateJournalLowSteps  uint64

	CallTraceHighEpochs uint64
	CallTraceLowEpochs  uint64
	CallTraceHighBytes  uint64
	CallTraceLowBytes   uint64

	ChainEpochHighEpochs uint64
	ChainEpochLowEpochs  uint64
	ChainEpochHighBytes  uint64
	ChainEpochLowBytes   uint64

	MinFreeHighBytes uint64
	MinFreeLowBytes  uint64

	PollInterval     time.Duration
	MetricsNamespace string
	Now              func() time.Time // test seam; defaults to time.Now
	Probes           BackpressureProbes
}

// BackpressureSnapshot is an immutable point-in-time observation of all
// backpressure latches and underlying probe readings.
type BackpressureSnapshot struct {
	Enabled                bool
	Holding                bool
	Reasons                BackpressureReason
	StateJournalBytes      uint64
	StateJournalSteps      uint64
	CallTraceBytes         uint64
	CallTraceEpochs        uint64
	ChainReadyEpochs       uint64
	ChainUnfrozenBytes     uint64
	ChainDataStalled       bool
	ChainDataL0Sublevels   int
	ChainDataMemTableBytes uint64
	ChainDataMemTableCount int64
	DiskAvailBytes         uint64
	HoldTransitions        uint64
	HoldDuration           time.Duration
	Since                  time.Time
	EvaluatedAt            time.Time
}

type backpressureMetrics struct {
	enabled            *metrics.Gauge
	holding            *metrics.Gauge
	reasonBits         *metrics.Gauge
	holdTransitions    *metrics.Gauge
	holdDurationNs     *metrics.Gauge
	stateJournalBytes  *metrics.Gauge
	stateJournalSteps  *metrics.Gauge
	callTraceBytes     *metrics.Gauge
	callTraceEpochs    *metrics.Gauge
	chainReadyEpochs   *metrics.Gauge
	chainUnfrozenBytes *metrics.Gauge
	chainDataStalled   *metrics.Gauge
	chainDataL0        *metrics.Gauge
	diskAvailBytes     *metrics.Gauge
}

func newBackpressureMetrics(namespace string) backpressureMetrics {
	if namespace == "" {
		namespace = defaultBackpressureMetricsNamespace
	}
	if !strings.HasSuffix(namespace, "/") {
		namespace += "/"
	}
	return backpressureMetrics{
		enabled:            metrics.GetOrRegisterGauge(namespace+"enabled", nil),
		holding:            metrics.GetOrRegisterGauge(namespace+"holding", nil),
		reasonBits:         metrics.GetOrRegisterGauge(namespace+"reason_bits", nil),
		holdTransitions:    metrics.GetOrRegisterGauge(namespace+"hold_transitions", nil),
		holdDurationNs:     metrics.GetOrRegisterGauge(namespace+"hold_duration_ns", nil),
		stateJournalBytes:  metrics.GetOrRegisterGauge(namespace+"state_journal_bytes", nil),
		stateJournalSteps:  metrics.GetOrRegisterGauge(namespace+"state_journal_steps", nil),
		callTraceBytes:     metrics.GetOrRegisterGauge(namespace+"calltrace_bytes", nil),
		callTraceEpochs:    metrics.GetOrRegisterGauge(namespace+"calltrace_epochs", nil),
		chainReadyEpochs:   metrics.GetOrRegisterGauge(namespace+"chain_ready_epochs", nil),
		chainUnfrozenBytes: metrics.GetOrRegisterGauge(namespace+"chain_unfrozen_bytes", nil),
		chainDataStalled:   metrics.GetOrRegisterGauge(namespace+"chaindata_stalled", nil),
		chainDataL0:        metrics.GetOrRegisterGauge(namespace+"chaindata_l0", nil),
		diskAvailBytes:     metrics.GetOrRegisterGauge(namespace+"disk_avail_bytes", nil),
	}
}

// BackpressureController implements closed-loop hysteresis admission control
// for foreground bulk sync while background Tier-0 lanes drain at 100% duty.
type BackpressureController struct {
	cfg     BackpressureConfig
	metrics backpressureMetrics

	// Lock-free hot-path indicator read by SyncService and ResourceScheduler.
	holding atomic.Bool

	// Non-blocking try-lock so slow external probes (ChainDataPressure /
	// DiskAvailBytes) run strictly outside c.mu without blocking NotifyProgress,
	// WaitUntilReady, or Snapshot, and concurrent callers never pile up behind a
	// stalled FS/Pebble probe.
	slowProbeInFlight atomic.Bool
	slowSequence      atomic.Uint64

	mu                   sync.Mutex
	reasons              BackpressureReason
	publishedSequence    uint64
	holdTransitions      uint64
	holdAccum            time.Duration
	holdSince            time.Time
	lastSnap             BackpressureSnapshot
	hasLastChainPressure bool
	lastChainPressure    StoragePressure
	hasLastDisk          bool
	lastDiskAvail        uint64
	lastDiskTotal        uint64
	lastDiskOK           bool
	wakeCh               chan struct{}
	nextOnReleaseID      uint64
	onRelease            []onReleaseHookEntry
}

type onReleaseHookEntry struct {
	id uint64
	fn func()
}

func resolveThresholdPair(name string, high, low, defHigh, defLow uint64) (uint64, uint64, error) {
	if high == 0 && low == 0 {
		return defHigh, defLow, nil
	}
	if high == 0 {
		return 0, 0, fmt.Errorf("backpressure: %s low=%d set without high", name, low)
	}
	if low == 0 && high > 1 {
		low = high / 2
	}
	if low >= high {
		return 0, 0, fmt.Errorf("backpressure: %s requires low (%d) < high (%d)", name, low, high)
	}
	return high, low, nil
}

// NewBackpressureController validates cfg, applies production defaults, and
// constructs a BackpressureController.
func NewBackpressureController(cfg BackpressureConfig) (*BackpressureController, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultBackpressurePollInterval
	}

	var err error
	if cfg.StateJournalHighBytes, cfg.StateJournalLowBytes, err = resolveThresholdPair(
		"state_journal_bytes", cfg.StateJournalHighBytes, cfg.StateJournalLowBytes,
		DefaultBackpressureStateJournalHighBytes, DefaultBackpressureStateJournalLowBytes,
	); err != nil {
		return nil, err
	}
	if cfg.StateJournalHighSteps, cfg.StateJournalLowSteps, err = resolveThresholdPair(
		"state_journal_steps", cfg.StateJournalHighSteps, cfg.StateJournalLowSteps,
		DefaultBackpressureStateJournalHighSteps, DefaultBackpressureStateJournalLowSteps,
	); err != nil {
		return nil, err
	}
	if cfg.CallTraceHighEpochs, cfg.CallTraceLowEpochs, err = resolveThresholdPair(
		"calltrace_epochs", cfg.CallTraceHighEpochs, cfg.CallTraceLowEpochs,
		DefaultBackpressureCallTraceHighEpochs, DefaultBackpressureCallTraceLowEpochs,
	); err != nil {
		return nil, err
	}
	if cfg.CallTraceHighBytes, cfg.CallTraceLowBytes, err = resolveThresholdPair(
		"calltrace_bytes", cfg.CallTraceHighBytes, cfg.CallTraceLowBytes,
		DefaultBackpressureCallTraceHighBytes, DefaultBackpressureCallTraceLowBytes,
	); err != nil {
		return nil, err
	}
	if cfg.ChainEpochHighEpochs, cfg.ChainEpochLowEpochs, err = resolveThresholdPair(
		"chain_epoch_epochs", cfg.ChainEpochHighEpochs, cfg.ChainEpochLowEpochs,
		DefaultBackpressureChainEpochHighEpochs, DefaultBackpressureChainEpochLowEpochs,
	); err != nil {
		return nil, err
	}
	if cfg.ChainEpochHighBytes, cfg.ChainEpochLowBytes, err = resolveThresholdPair(
		"chain_epoch_bytes", cfg.ChainEpochHighBytes, cfg.ChainEpochLowBytes,
		DefaultBackpressureChainEpochHighBytes, DefaultBackpressureChainEpochLowBytes,
	); err != nil {
		return nil, err
	}
	if cfg.MinFreeHighBytes > 0 || cfg.MinFreeLowBytes > 0 {
		if cfg.MinFreeHighBytes == 0 {
			return nil, errors.New("backpressure: disk min_free_low set without min_free_high")
		}
		if cfg.MinFreeLowBytes == 0 {
			cfg.MinFreeLowBytes = cfg.MinFreeHighBytes * 2
		}
		if cfg.MinFreeLowBytes <= cfg.MinFreeHighBytes {
			return nil, fmt.Errorf("backpressure: disk requires min_free_low (%d) > min_free_high (%d)", cfg.MinFreeLowBytes, cfg.MinFreeHighBytes)
		}
	}

	c := &BackpressureController{
		cfg:     cfg,
		metrics: newBackpressureMetrics(cfg.MetricsNamespace),
		wakeCh:  make(chan struct{}),
		lastSnap: BackpressureSnapshot{
			Enabled: cfg.Enabled,
		},
	}
	c.publishMetrics(c.lastSnap)
	return c, nil
}

// HoldingFast returns the current latched hold state with a single atomic load
// (zero locks, zero probe calls). Suitable for hot import-loop checks.
func (c *BackpressureController) HoldingFast() bool {
	if c == nil || !c.cfg.Enabled {
		return false
	}
	return c.holding.Load()
}

// HasTier0Backlog reports (O(1), lock-free) whether any Tier-0 drain lane
// currently has at least one sealed/complete unit ready to process.
func (c *BackpressureController) HasTier0Backlog() bool {
	if c == nil {
		return false
	}
	var stateSteps, ctEpochs, chainEpochs uint64
	if c.cfg.Probes.StateJournalBacklog != nil {
		_, stateSteps = c.cfg.Probes.StateJournalBacklog()
	}
	if c.cfg.Probes.CallTraceJournalBacklog != nil {
		_, ctEpochs = c.cfg.Probes.CallTraceJournalBacklog()
	}
	if c.cfg.Probes.ChainEpochBacklog != nil {
		chainEpochs, _ = c.cfg.Probes.ChainEpochBacklog()
	}
	return stateSteps > 0 || ctEpochs > 0 || chainEpochs > 0
}

// AdmissionReady refreshes all O(1) probes, updates hysteresis latches, and
// reports whether foreground bulk import may proceed. Always returns true when
// the controller is nil or disabled.
func (c *BackpressureController) AdmissionReady() bool {
	if c == nil || !c.cfg.Enabled {
		return true
	}
	c.refreshForAdmission(context.Background())
	snap, _ := c.evaluate(false, nil)
	return !snap.Holding
}

// OnRelease registers a non-blocking callback invoked whenever Holding
// transitions from true to false (e.g. SyncService.drainBufferedBlocks or
// ResourceScheduler.NotifyBudgetChanged). Callbacks always run outside c.mu.
func (c *BackpressureController) OnRelease(fn func()) {
	_ = c.OnReleaseWithCancel(fn)
}

// OnReleaseWithCancel registers an OnRelease callback and returns an idempotent
// unsubscribe closure so stopped services do not accumulate stale hooks.
func (c *BackpressureController) OnReleaseWithCancel(fn func()) func() {
	if c == nil || fn == nil {
		return func() {}
	}
	c.mu.Lock()
	c.nextOnReleaseID++
	id := c.nextOnReleaseID
	c.onRelease = append(c.onRelease, onReleaseHookEntry{id: id, fn: fn})
	c.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			for i, entry := range c.onRelease {
				if entry.id == id {
					next := make([]onReleaseHookEntry, 0, len(c.onRelease)-1)
					next = append(next, c.onRelease[:i]...)
					next = append(next, c.onRelease[i+1:]...)
					c.onRelease = next
					break
				}
			}
			c.mu.Unlock()
		})
	}
}

// Evaluate reads all configured probes (sampling blocking FS/Pebble probes
// outside c.mu), updates per-dimension hysteresis latches, updates metrics,
// wakes blocked WaitUntilReady callers and invokes OnRelease callbacks if
// Holding transitions true -> false.
func (c *BackpressureController) Evaluate() BackpressureSnapshot {
	var sample *slowSample
	if seq := c.reserveSample(); seq != 0 {
		defer c.slowProbeInFlight.Store(false)
		sample = c.sample(seq)
	}
	snap, _ := c.evaluate(false, sample)
	return snap
}

// NotifyProgress is called by Tier-0 lanes (StateHistory, CallTraces,
// ChainEpoch) immediately after completing and reclaiming a sealed extent or
// epoch. Re-evaluates hysteresis latches and wakes waiting foreground callers
// in < 1ms when Holding clears.
func (c *BackpressureController) NotifyProgress() {
	if c == nil {
		return
	}
	c.mu.Lock()
	needSlow := c.reasons&(BackpressureDiskSpace|BackpressureChainDataPebble) != 0
	c.mu.Unlock()
	if needSlow {
		c.refreshAsync()
	}
	c.evaluate(false, nil)
}

type slowSample struct {
	sequence     uint64
	pressure     StoragePressure
	avail, total uint64
	diskOK       bool
}

func (c *BackpressureController) reserveSample() uint64 {
	if c == nil || !c.cfg.Enabled || (c.cfg.Probes.ChainDataPressure == nil && c.cfg.Probes.DiskAvailBytes == nil) || !c.slowProbeInFlight.CompareAndSwap(false, true) {
		return 0
	}
	return c.slowSequence.Add(1)
}

func (c *BackpressureController) sample(seq uint64) *slowSample {
	sample := &slowSample{sequence: seq}
	if probe := c.cfg.Probes.ChainDataPressure; probe != nil {
		sample.pressure = probe()
	}
	if probe := c.cfg.Probes.DiskAvailBytes; probe != nil {
		sample.avail, sample.total, sample.diskOK = probe()
	}
	return sample
}

// At most one goroutine can be stuck in Statfs or the Pebble mutex. Keep
// ownership through publication, including when the initiating caller leaves.
func (c *BackpressureController) refreshAsync() <-chan struct{} {
	seq := c.reserveSample()
	if seq == 0 {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer c.slowProbeInFlight.Store(false)
		c.evaluate(false, c.sample(seq))
	}()
	return done
}

// Use fresh results for normally fast probes, but bound latency on the sync
// path. Concurrent callers use the cache immediately.
func (c *BackpressureController) refreshForAdmission(ctx context.Context) {
	if done := c.refreshAsync(); done != nil {
		timer := time.NewTimer(5 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-done:
		case <-ctx.Done():
		case <-timer.C:
		}
	}
}

func (c *BackpressureController) evaluate(needWaitCh bool, sample *slowSample) (BackpressureSnapshot, chan struct{}) {
	if c == nil {
		return BackpressureSnapshot{}, nil
	}
	if !c.cfg.Enabled {
		return BackpressureSnapshot{EvaluatedAt: c.cfg.Now()}, nil
	}
	c.mu.Lock()
	if sample != nil && sample.sequence > c.publishedSequence {
		c.publishedSequence = sample.sequence
		c.lastChainPressure = sample.pressure
		c.hasLastChainPressure = c.cfg.Probes.ChainDataPressure != nil
		c.lastDiskAvail, c.lastDiskTotal, c.lastDiskOK = sample.avail, sample.total, sample.diskOK
		c.hasLastDisk = c.cfg.Probes.DiskAvailBytes != nil
	}
	now := c.cfg.Now()

	// Sample O(1) lock-free atomic probes under c.mu so concurrent Evaluate and
	// NotifyProgress calls remain strictly linearizable: an older probe
	// snapshot can never overwrite a newer post-drain release and re-latch Holding.
	// OnRelease callbacks are still invoked strictly outside c.mu below.
	var (
		stateBytes, stateSteps  uint64
		ctBytes, ctEpochs       uint64
		chainEpochs, chainBytes uint64
		chainPressure           StoragePressure
		hasChainPressure        bool
		diskAvail, diskTotal    uint64
		diskOK                  bool
		hasDiskSample           bool
	)
	if c.cfg.Probes.StateJournalBacklog != nil {
		stateBytes, stateSteps = c.cfg.Probes.StateJournalBacklog()
	}
	if c.cfg.Probes.CallTraceJournalBacklog != nil {
		ctBytes, ctEpochs = c.cfg.Probes.CallTraceJournalBacklog()
	}
	if c.cfg.Probes.ChainEpochBacklog != nil {
		chainEpochs, chainBytes = c.cfg.Probes.ChainEpochBacklog()
	}
	if c.hasLastChainPressure {
		chainPressure = c.lastChainPressure
		hasChainPressure = true
	}
	if c.hasLastDisk {
		diskAvail = c.lastDiskAvail
		diskTotal = c.lastDiskTotal
		diskOK = c.lastDiskOK
		hasDiskSample = true
	}

	prevReasons := c.reasons
	prevHolding := prevReasons != BackpressureNone

	var nextReasons BackpressureReason

	// 1. State History Journal (sealed extents <= durableStageFinish).
	if c.cfg.Probes.StateJournalBacklog != nil {
		was := prevReasons&BackpressureStateJournal != 0
		hitHigh := stateBytes >= c.cfg.StateJournalHighBytes || stateSteps >= c.cfg.StateJournalHighSteps
		belowLow := stateBytes <= c.cfg.StateJournalLowBytes && stateSteps <= c.cfg.StateJournalLowSteps
		if hitHigh || (was && !belowLow) {
			nextReasons |= BackpressureStateJournal
		}
	}

	// 2. CallTraces Journal (complete sealed 65,536-block epochs <= durableStageFinish).
	if c.cfg.Probes.CallTraceJournalBacklog != nil {
		was := prevReasons&BackpressureCallTraceJournal != 0
		hitHigh := ctEpochs >= c.cfg.CallTraceHighEpochs || ctBytes >= c.cfg.CallTraceHighBytes
		belowLow := ctEpochs <= c.cfg.CallTraceLowEpochs && ctBytes <= c.cfg.CallTraceLowBytes
		if hitHigh || (was && !belowLow) {
			nextReasons |= BackpressureCallTraceJournal
		}
	}

	// 3. Chain Epoch Finalizer (complete unfrozen 65,536-block segments).
	// Unfrozen bytes without at least one complete ready epoch are not yet
	// drainable by EpochRunner and must never latch foreground backpressure.
	if c.cfg.Probes.ChainEpochBacklog != nil {
		was := prevReasons&BackpressureChainEpoch != 0
		hitHigh := chainEpochs > 0 && (chainEpochs >= c.cfg.ChainEpochHighEpochs || chainBytes >= c.cfg.ChainEpochHighBytes)
		belowLow := chainEpochs == 0 || (chainEpochs <= c.cfg.ChainEpochLowEpochs && chainBytes <= c.cfg.ChainEpochLowBytes)
		if hitHigh || (was && !belowLow) {
			nextReasons |= BackpressureChainEpoch
		}
	}

	// 4. chaindata/ Pebble hard engine stall (strictly chaindata only).
	if c.cfg.Probes.ChainDataPressure != nil && hasChainPressure && isFreshPressureSample(chainPressure, now) {
		was := prevReasons&BackpressureChainDataPebble != 0
		hitHigh := chainPressure.HardLimitReached(now)
		belowLow := isChainDataPressureLow(chainPressure)
		if hitHigh || (was && !belowLow) {
			nextReasons |= BackpressureChainDataPebble
		}
	} else {
		// A delayed or unavailable observation is not evidence of recovery.
		nextReasons |= prevReasons & BackpressureChainDataPebble
	}

	// 5. Output volume free-space floor.
	// A partial sample (nonzero total but !diskOK) cannot establish
	// available space on every volume. A total outage preserves the latch.
	if c.cfg.Probes.DiskAvailBytes != nil && hasDiskSample {
		if diskOK {
			minHigh, minLow := c.effectiveDiskThresholds(diskTotal)
			if minHigh > 0 {
				was := prevReasons&BackpressureDiskSpace != 0
				hitHigh := diskAvail < minHigh
				aboveLow := diskAvail >= minLow
				if hitHigh || (was && !aboveLow) {
					nextReasons |= BackpressureDiskSpace
				}
			}
		} else if diskTotal > 0 || prevReasons&BackpressureDiskSpace != 0 {
			nextReasons |= BackpressureDiskSpace
		}
	}

	holding := nextReasons != BackpressureNone
	c.reasons = nextReasons
	c.holding.Store(holding)

	var releaseHooks []func()
	switch {
	case !prevHolding && holding:
		c.holdTransitions++
		c.holdSince = now
	case prevHolding && !holding:
		if !c.holdSince.IsZero() && now.After(c.holdSince) {
			c.holdAccum += now.Sub(c.holdSince)
		}
		c.holdSince = time.Time{}
		close(c.wakeCh)
		c.wakeCh = make(chan struct{})
		if len(c.onRelease) > 0 {
			releaseHooks = make([]func(), len(c.onRelease))
			for i, entry := range c.onRelease {
				releaseHooks[i] = entry.fn
			}
		}
	}

	totalHold := c.holdAccum
	if holding && !c.holdSince.IsZero() && now.After(c.holdSince) {
		totalHold += now.Sub(c.holdSince)
	}

	snap := BackpressureSnapshot{
		Enabled:                true,
		Holding:                holding,
		Reasons:                nextReasons,
		StateJournalBytes:      stateBytes,
		StateJournalSteps:      stateSteps,
		CallTraceBytes:         ctBytes,
		CallTraceEpochs:        ctEpochs,
		ChainReadyEpochs:       chainEpochs,
		ChainUnfrozenBytes:     chainBytes,
		ChainDataStalled:       chainPressure.WriteStalled,
		ChainDataL0Sublevels:   chainPressure.L0Sublevels,
		ChainDataMemTableBytes: chainPressure.MemTableBytes,
		ChainDataMemTableCount: chainPressure.MemTableCount,
		DiskAvailBytes:         diskAvail,
		HoldTransitions:        c.holdTransitions,
		HoldDuration:           totalHold,
		Since:                  c.holdSince,
		EvaluatedAt:            now,
	}
	c.lastSnap = snap
	var ch chan struct{}
	if needWaitCh {
		ch = c.wakeCh
	}
	c.mu.Unlock()

	c.publishMetrics(snap)
	for _, fn := range releaseHooks {
		fn()
	}
	return snap, ch
}

// WaitUntilReady returns nil immediately if admission is open, or blocks until
// backpressure clears (woken in < 1ms by NotifyProgress, with a PollInterval
// fallback for Pebble/disk recovery) or ctx is canceled.
func (c *BackpressureController) WaitUntilReady(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c == nil || !c.cfg.Enabled {
		return nil
	}

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.refreshForAdmission(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		snap, ch := c.evaluate(true, nil)
		if !snap.Holding {
			return nil
		}
		if timer == nil {
			timer = time.NewTimer(c.cfg.PollInterval)
		} else {
			timer.Reset(c.cfg.PollInterval)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}

// Snapshot returns the most recently evaluated BackpressureSnapshot without
// invoking probes.
func (c *BackpressureController) Snapshot() BackpressureSnapshot {
	if c == nil {
		return BackpressureSnapshot{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastSnap
}

func (c *BackpressureController) effectiveDiskThresholds(total uint64) (high, low uint64) {
	if c.cfg.MinFreeHighBytes > 0 {
		return c.cfg.MinFreeHighBytes, c.cfg.MinFreeLowBytes
	}
	return defaultDiskThresholds(total)
}

func defaultDiskThresholds(total uint64) (high, low uint64) {
	if total < 3 {
		return 0, 0
	}
	high = max(defaultMinFreeFloorHighBytes, total/50)
	low = max(defaultMinFreeFloorLowBytes, total/25)
	// Keep 0 < high < low < total even on small volumes (<= 4 GiB) where the
	// fixed 2 GiB / 4 GiB floors would otherwise clamp low == total and make
	// disk-space backpressure unrecoverable once latched.
	if low >= total {
		high = max(uint64(1), total/50)
		low = max(high+1, total/25)
		if low >= total {
			low = total - 1
			if high >= low {
				high = low - 1
			}
		}
	}
	if high == 0 {
		return 0, 0
	}
	return high, low
}

func isFreshPressureSample(p StoragePressure, now time.Time) bool {
	if !p.Available || p.SampledAt.IsZero() {
		return false
	}
	age := now.Sub(p.SampledAt)
	return age <= 15*time.Second && age >= -time.Second
}

func isChainDataPressureLow(p StoragePressure) bool {
	if p.WriteStalled {
		return false
	}
	if p.MemTableStopWritesThreshold > 0 {
		lowMultiplier := uint64(max(1, p.MemTableStopWritesThreshold/2))
		if p.MemTableSizeBytes > 0 {
			if q, rem := p.MemTableBytes/p.MemTableSizeBytes, p.MemTableBytes%p.MemTableSizeBytes; q > lowMultiplier || (q == lowMultiplier && rem > 0) {
				return false
			}
		} else if p.MemTableCount > int64(lowMultiplier) {
			return false
		}
	}
	if p.L0StopWritesThreshold > 0 && p.l0Overlap() > p.L0StopWritesThreshold/2 {
		return false
	}
	return true
}

func (c *BackpressureController) publishMetrics(s BackpressureSnapshot) {
	boolGauge := func(v bool) int64 {
		if v {
			return 1
		}
		return 0
	}
	c.metrics.enabled.Update(boolGauge(s.Enabled))
	c.metrics.holding.Update(boolGauge(s.Holding))
	c.metrics.reasonBits.Update(int64(s.Reasons))
	c.metrics.holdTransitions.Update(saturatingInt64(s.HoldTransitions))
	c.metrics.holdDurationNs.Update(s.HoldDuration.Nanoseconds())
	c.metrics.stateJournalBytes.Update(saturatingInt64(s.StateJournalBytes))
	c.metrics.stateJournalSteps.Update(saturatingInt64(s.StateJournalSteps))
	c.metrics.callTraceBytes.Update(saturatingInt64(s.CallTraceBytes))
	c.metrics.callTraceEpochs.Update(saturatingInt64(s.CallTraceEpochs))
	c.metrics.chainReadyEpochs.Update(saturatingInt64(s.ChainReadyEpochs))
	c.metrics.chainUnfrozenBytes.Update(saturatingInt64(s.ChainUnfrozenBytes))
	c.metrics.chainDataStalled.Update(boolGauge(s.ChainDataStalled))
	c.metrics.chainDataL0.Update(int64(s.ChainDataL0Sublevels))
	c.metrics.diskAvailBytes.Update(saturatingInt64(s.DiskAvailBytes))
}

// NewCachedDiskAvailProbe aggregates output volumes for DiskAvailBytes.
// A partial observation must never release a hold on a missing volume.
// The per-path probe reports available bytes, total bytes and success.
func NewCachedDiskAvailProbe(paths []string, ttl time.Duration, probe func(string) (uint64, uint64, bool)) func() (uint64, uint64, bool) {
	if len(paths) == 0 || probe == nil {
		return nil
	}
	paths = append([]string(nil), paths...)
	var mu sync.Mutex
	var expires time.Time
	var avail, total uint64
	var ok bool
	return func() (uint64, uint64, bool) {
		mu.Lock()
		defer mu.Unlock()
		if time.Now().Before(expires) {
			return avail, total, ok
		}
		expires = time.Now().Add(ttl)
		complete := true
		var worstAvail, worstTotal uint64
		worst := -1
		for _, path := range paths {
			a, t, valid := probe(path)
			if !valid || t == 0 {
				complete = false
				continue
			}
			high, low := defaultDiskThresholds(t)
			tier := 0
			if a < high {
				tier = 2
			} else if a < low {
				tier = 1
			}
			if tier > worst || (tier == worst && a < worstAvail) {
				worstAvail, worstTotal, worst = a, t, tier
			}
		}
		avail, total, ok = worstAvail, worstTotal, complete
		return avail, total, ok
	}
}
