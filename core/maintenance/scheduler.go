package maintenance

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
)

const (
	// DefaultSchedulerMaxMemoryBytes caps total concurrent background worker
	// heap reservations at 3 GiB inside GOMEMLIMIT=20GiB. All three Tier-0
	// lanes (1.5 GiB + 512 MiB + 512 MiB = 2.5 GiB) fit concurrently with
	// 512 MiB headroom.
	DefaultSchedulerMaxMemoryBytes uint64 = 3 << 30
	minAutoSchedulerMemoryBytes    uint64 = 256 << 20

	// DefaultSchedulerPollInterval bounds fallback re-evaluation in Acquire
	// when waiting on external lock-free predicates (TipFence, SyncActive,
	// HasTier0Backlog, BackpressureActive) that do not directly broadcast waitCh.
	DefaultSchedulerPollInterval = 25 * time.Millisecond

	// DefaultSchedulerSyncMaxCPUWorkers bounds background compression/sort
	// workers during bulk sync on a 16 vCPU host, leaving 6 cores for
	// foreground block execution, signature prewarm, async commit, and Pebble.
	DefaultSchedulerSyncMaxCPUWorkers = 10

	// DefaultSchedulerIdleMaxCPUWorkers expands background CPU concurrency
	// when bulk sync is inactive (live tip uses < 5% of one core).
	DefaultSchedulerIdleMaxCPUWorkers = 14

	// DefaultTier1SyncMaxMemoryBytes and DefaultTier1SyncMaxCPUWorkers bound
	// opportunistic Tier-1 maintenance while bulk sync is active (and only
	// when Tier-0 has no pending backlog and backpressure is inactive).
	DefaultTier1SyncMaxMemoryBytes uint64 = 512 << 20
	DefaultTier1SyncMaxCPUWorkers         = 2

	defaultSchedulerMetricsNamespace = "maintenance/scheduler/"
)

var (
	// ErrSchedulerClosed is returned by Acquire after ResourceScheduler.Close.
	ErrSchedulerClosed = errors.New("maintenance: resource scheduler closed")
	// ErrInvalidResourceRequest indicates an unknown lane or malformed request.
	ErrInvalidResourceRequest = errors.New("maintenance: invalid resource request")
	// ErrRequestExceedsBudget indicates a request cannot ever fit in the
	// scheduler's configured memory or CPU envelope.
	ErrRequestExceedsBudget = errors.New("maintenance: resource request exceeds scheduler budget")
	// ErrTier1Preempted is returned by ResourceLease.YieldIfNeeded when an
	// active Tier-1 lease must release its budget for Tier-0 drain or
	// foreground backpressure recovery.
	ErrTier1Preempted = errors.New("maintenance: tier-1 lease preempted by tier-0 drain")
)

// LaneID identifies a disjoint background maintenance subsystem.
type LaneID uint8

const (
	LaneStateHistory   LaneID = iota // Tier 0: Archive Journal -> StateHistory V7+V13
	LaneCallTraces                   // Tier 0: Archive Journal -> CallTraces .cti
	LaneChainEpoch                   // Tier 0: chaindata -> EventLog V8 + Ancient V2 + tx-index V4
	LaneColdCompaction               // Tier 1: V7/V13, .cti, tx-index merges & CompactRouting
	LaneMaintenanceAux               // Tier 1: retired GC, aux cleanup, latest/catalog builds
	laneCount
)

// Valid reports whether l is a known scheduler lane.
func (l LaneID) Valid() bool {
	return l < laneCount
}

// Tier returns 0 for critical drain lanes (StateHistory, CallTraces,
// ChainEpoch) and 1 for strictly opportunistic maintenance lanes.
func (l LaneID) Tier() uint8 {
	switch l {
	case LaneStateHistory, LaneCallTraces, LaneChainEpoch:
		return 0
	default:
		return 1
	}
}

// String returns the canonical snake_case metric/log name for l.
func (l LaneID) String() string {
	switch l {
	case LaneStateHistory:
		return "state_history"
	case LaneCallTraces:
		return "call_traces"
	case LaneChainEpoch:
		return "chain_epoch"
	case LaneColdCompaction:
		return "cold_compaction"
	case LaneMaintenanceAux:
		return "maintenance_aux"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(l))
	}
}

// SchedulerConfig configures a ResourceScheduler. Zero values select safe
// production defaults calibrated for a 16 vCPU / GOMEMLIMIT=20GiB node.
type SchedulerConfig struct {
	// MaxMemoryBytes bounds total concurrent background RAM reservations.
	// Zero auto-selects DefaultSchedulerMaxMemoryBytes (3 GiB), scaled down
	// proportionally if GOMEMLIMIT is explicitly set below 18 GiB.
	MaxMemoryBytes uint64

	// SyncMaxCPUWorkers bounds background worker tokens during bulk sync.
	// Zero uses DefaultSchedulerSyncMaxCPUWorkers (10).
	SyncMaxCPUWorkers int

	// IdleMaxCPUWorkers bounds background worker tokens when sync is idle.
	// Zero uses DefaultSchedulerIdleMaxCPUWorkers (14) (floored at SyncMaxCPUWorkers).
	IdleMaxCPUWorkers int

	// Tier1SyncMaxMemoryBytes caps a single opportunistic Tier-1 grant while
	// sync is active (0 -> DefaultTier1SyncMaxMemoryBytes = 512 MiB).
	Tier1SyncMaxMemoryBytes uint64

	// Tier1SyncMaxCPUWorkers caps a single opportunistic Tier-1 grant while
	// sync is active (0 -> DefaultTier1SyncMaxCPUWorkers = 2).
	Tier1SyncMaxCPUWorkers int

	// SyncActive optionally provides an external lock-free sync-state reader.
	// When nil, ResourceScheduler.UpdateSyncActive controls the mode.
	SyncActive func() bool

	// HasTier0Backlog optionally reports (O(1), lock-free) whether any Tier-0
	// lane has sealed/complete drainable units waiting. When true, Tier-1
	// admissions are denied and active Tier-1 leases observe ShouldYield()=true.
	HasTier0Backlog func() bool

	// BackpressureActive optionally reports (O(1), lock-free) whether foreground
	// backpressure is currently holding. When true, Tier-1 admissions are denied
	// and active Tier-1 leases observe ShouldYield()=true so 100% of background
	// resources drain Tier-0.
	BackpressureActive func() bool

	// TipFence optionally attaches a foreground priority fence consulted ONLY
	// by Tier-1 leases when sync is inactive (live-tip / witness latency guard).
	// Never consulted during bulk sync and never blocks Tier-0 lanes.
	TipFence *BlockInsertPriorityFence

	// PollInterval bounds fallback re-checks in Acquire when blocked by
	// external lock-free predicates (TipFence, SyncActive, HasTier0Backlog,
	// BackpressureActive). Zero uses DefaultSchedulerPollInterval (25ms).
	PollInterval time.Duration

	// MetricsNamespace prefixes scheduler gauges/counters.
	// Defaults to "maintenance/scheduler/".
	MetricsNamespace string
}

// ResourceRequest describes a bounded background job's resource reservation.
type ResourceRequest struct {
	Lane          LaneID
	MemoryBytes   uint64
	CPUWorkers    int // desired worker tokens (<= 0 defaults to 1)
	MinCPUWorkers int // minimum elastic grant (<= 0 defaults to CPUWorkers)
}

// LaneStats snapshots per-lane execution and contention counters.
type LaneStats struct {
	Active       bool
	MemoryBytes  uint64
	CPUWorkers   int
	Acquisitions uint64
	WaitDuration time.Duration
	HoldDuration time.Duration
}

// SchedulerStats snapshots global and per-lane ResourceScheduler state.
type SchedulerStats struct {
	SyncActive       bool
	Closed           bool
	MemoryUsedBytes  uint64
	MemoryLimitBytes uint64
	CPUUsed          int
	CPULimit         int
	Tier0Waiters     int64
	Tier1Yields      uint64
	Lanes            [laneCount]LaneStats
}

type laneMetrics struct {
	active       *metrics.Gauge
	acquisitions *metrics.Gauge
	waitNs       *metrics.Gauge
	holdNs       *metrics.Gauge
}

type schedulerMetrics struct {
	memUsed      *metrics.Gauge
	memLimit     *metrics.Gauge
	cpuUsed      *metrics.Gauge
	cpuLimit     *metrics.Gauge
	tier0Waiters *metrics.Gauge
	tier1Yields  *metrics.Gauge
	lanes        [laneCount]laneMetrics
}

func newSchedulerMetrics(namespace string) schedulerMetrics {
	if namespace == "" {
		namespace = defaultSchedulerMetricsNamespace
	}
	if !strings.HasSuffix(namespace, "/") {
		namespace += "/"
	}
	m := schedulerMetrics{
		memUsed:      metrics.GetOrRegisterGauge(namespace+"memory_used_bytes", nil),
		memLimit:     metrics.GetOrRegisterGauge(namespace+"memory_limit_bytes", nil),
		cpuUsed:      metrics.GetOrRegisterGauge(namespace+"cpu_used", nil),
		cpuLimit:     metrics.GetOrRegisterGauge(namespace+"cpu_limit", nil),
		tier0Waiters: metrics.GetOrRegisterGauge(namespace+"tier0_waiters", nil),
		tier1Yields:  metrics.GetOrRegisterGauge(namespace+"tier1_yields", nil),
	}
	for id := LaneID(0); id < laneCount; id++ {
		prefix := namespace + "lane/" + id.String() + "/"
		m.lanes[id] = laneMetrics{
			active:       metrics.GetOrRegisterGauge(prefix+"active", nil),
			acquisitions: metrics.GetOrRegisterGauge(prefix+"acquisitions", nil),
			waitNs:       metrics.GetOrRegisterGauge(prefix+"wait_ns", nil),
			holdNs:       metrics.GetOrRegisterGauge(prefix+"hold_ns", nil),
		}
	}
	return m
}

type tier0Waiter struct {
	req       ResourceRequest
	waitStart time.Time
	wakeCh    chan struct{}
	lease     *ResourceLease
	closed    bool
}

// ResourceScheduler coordinates disjoint background maintenance lanes within a
// shared bounded RAM and CPU worker budget. Tier-0 lanes run concurrently at
// 100% duty with zero cooldowns; Tier-1 lanes are strictly opportunistic and
// yield immediately when Tier-0 has queued work or backpressure is active.
type ResourceScheduler struct {
	cfg     SchedulerConfig
	metrics schedulerMetrics

	syncActive   atomic.Bool
	tier0Waiters atomic.Int64
	tier1Yields  atomic.Uint64

	mu           sync.Mutex
	closed       bool
	waitCh       chan struct{}
	tier1Waiters int
	tier0Queue   []*tier0Waiter
	usedMem      uint64
	usedCPU      int
	laneActive   [laneCount]bool
	laneMem      [laneCount]uint64
	laneCPU      [laneCount]int
	laneAcq      [laneCount]uint64
	laneWaitNs   [laneCount]int64
	laneHoldNs   [laneCount]int64
}

func resolveAutoMaxMemoryBytes() uint64 {
	limit := debug.SetMemoryLimit(-1)
	if limit <= 0 || limit == math.MaxInt64 {
		return DefaultSchedulerMaxMemoryBytes
	}
	scaled := uint64(limit) / 6
	if scaled < minAutoSchedulerMemoryBytes {
		return minAutoSchedulerMemoryBytes
	}
	if scaled > DefaultSchedulerMaxMemoryBytes {
		return DefaultSchedulerMaxMemoryBytes
	}
	return scaled
}

// NewResourceScheduler constructs a ResourceScheduler with resolved defaults.
func NewResourceScheduler(cfg SchedulerConfig) *ResourceScheduler {
	if cfg.MaxMemoryBytes == 0 {
		cfg.MaxMemoryBytes = resolveAutoMaxMemoryBytes()
	}
	if cfg.SyncMaxCPUWorkers <= 0 {
		cfg.SyncMaxCPUWorkers = DefaultSchedulerSyncMaxCPUWorkers
	}
	if cfg.IdleMaxCPUWorkers <= 0 {
		cfg.IdleMaxCPUWorkers = DefaultSchedulerIdleMaxCPUWorkers
	}
	if cfg.IdleMaxCPUWorkers < cfg.SyncMaxCPUWorkers {
		cfg.IdleMaxCPUWorkers = cfg.SyncMaxCPUWorkers
	}
	if cfg.Tier1SyncMaxMemoryBytes == 0 {
		cfg.Tier1SyncMaxMemoryBytes = DefaultTier1SyncMaxMemoryBytes
	}
	if cfg.Tier1SyncMaxCPUWorkers <= 0 {
		cfg.Tier1SyncMaxCPUWorkers = DefaultTier1SyncMaxCPUWorkers
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultSchedulerPollInterval
	}
	s := &ResourceScheduler{
		cfg:     cfg,
		metrics: newSchedulerMetrics(cfg.MetricsNamespace),
		waitCh:  make(chan struct{}),
	}
	if cfg.SyncActive != nil {
		s.syncActive.Store(cfg.SyncActive())
	}
	s.publishMetricsLocked()
	return s
}

// UpdateSyncActive updates the scheduler's sync-mode flag and wakes waiting
// callers (for example when transitioning from sync to idle expands CPU budget).
func (s *ResourceScheduler) UpdateSyncActive(active bool) {
	if s == nil {
		return
	}
	s.syncActive.Store(active)
	s.mu.Lock()
	s.dispatchTier0WaitersLocked()
	s.broadcastLocked()
	s.publishMetricsLocked()
	s.mu.Unlock()
}

// IsSyncActive reports whether the scheduler currently treats bulk sync as active.
func (s *ResourceScheduler) IsSyncActive() bool {
	if s == nil {
		return false
	}
	if s.cfg.SyncActive != nil {
		return s.cfg.SyncActive()
	}
	return s.syncActive.Load()
}

// NotifyBudgetChanged wakes blocked Acquire callers after external signals
// (such as BackpressureActive or HasTier0Backlog) clear.
func (s *ResourceScheduler) NotifyBudgetChanged() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.dispatchTier0WaitersLocked()
	s.broadcastLocked()
	s.mu.Unlock()
}

// Close shuts down the scheduler and unblocks any pending Acquire calls with
// ErrSchedulerClosed. Existing leases may still call Release safely.
func (s *ResourceScheduler) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		for _, w := range s.tier0Queue {
			w.closed = true
			close(w.wakeCh)
		}
		if len(s.tier0Queue) > 0 {
			s.tier0Queue = nil
			s.tier0Waiters.Store(0)
			s.metrics.tier0Waiters.Update(0)
		}
		s.broadcastLocked()
	}
	s.mu.Unlock()
	return nil
}

func (s *ResourceScheduler) broadcastLocked() {
	if s.tier1Waiters == 0 {
		return
	}
	close(s.waitCh)
	s.waitCh = make(chan struct{})
}

func (s *ResourceScheduler) hasBudgetContendedTier0WaiterLocked() bool {
	for _, w := range s.tier0Queue {
		if !s.laneActive[w.req.Lane] {
			return true
		}
	}
	return false
}

// dispatchTier0WaitersLocked hands off freed budget to queued Tier-0 waiters
// in strict FIFO order so a fast Tier-0 lane cannot starve sibling Tier-0 lanes.
func (s *ResourceScheduler) dispatchTier0WaitersLocked() {
	if len(s.tier0Queue) == 0 || s.closed {
		return
	}
	now := time.Now()
	kept := s.tier0Queue[:0]
	blockedBudget := false
	removed := 0
	for _, w := range s.tier0Queue {
		if s.laneActive[w.req.Lane] {
			// Waiting on its own lane's concurrency=1 slot rather than shared budget.
			kept = append(kept, w)
			continue
		}
		if blockedBudget {
			kept = append(kept, w)
			continue
		}
		if lease, ok := s.tryGrantDirectLocked(w.req, now.Sub(w.waitStart)); ok {
			w.lease = lease
			close(w.wakeCh)
			removed++
			continue
		}
		// Preserve strict FIFO ordering across budget-contended Tier-0 waiters
		// so smaller/faster sibling requests cannot starve the oldest waiter.
		blockedBudget = true
		kept = append(kept, w)
	}
	for i := len(kept); i < len(s.tier0Queue); i++ {
		s.tier0Queue[i] = nil
	}
	s.tier0Queue = kept
	if removed > 0 {
		cur := s.tier0Waiters.Add(-int64(removed))
		s.metrics.tier0Waiters.Update(cur)
	}
}

func (s *ResourceScheduler) effectiveMaxCPU() int {
	if s.IsSyncActive() {
		return s.cfg.SyncMaxCPUWorkers
	}
	return s.cfg.IdleMaxCPUWorkers
}

func (s *ResourceScheduler) tier1BlockedByDemand() bool {
	if s.tier0Waiters.Load() > 0 {
		return true
	}
	if s.cfg.BackpressureActive != nil && s.cfg.BackpressureActive() {
		return true
	}
	if s.cfg.HasTier0Backlog != nil && s.cfg.HasTier0Backlog() {
		return true
	}
	return false
}

func (s *ResourceScheduler) normalizeRequest(req ResourceRequest) (ResourceRequest, error) {
	if !req.Lane.Valid() {
		return req, fmt.Errorf("%w: lane %d", ErrInvalidResourceRequest, req.Lane)
	}
	if req.CPUWorkers <= 0 {
		req.CPUWorkers = 1
	}
	if req.MinCPUWorkers <= 0 {
		req.MinCPUWorkers = req.CPUWorkers
	}
	if req.MinCPUWorkers > req.CPUWorkers {
		return req, fmt.Errorf("%w: minCPU %d > cpu %d", ErrInvalidResourceRequest, req.MinCPUWorkers, req.CPUWorkers)
	}
	if req.MemoryBytes > s.cfg.MaxMemoryBytes {
		return req, fmt.Errorf("%w: lane %s requests %d bytes > max %d", ErrRequestExceedsBudget, req.Lane, req.MemoryBytes, s.cfg.MaxMemoryBytes)
	}
	maxPossibleCPU := s.cfg.IdleMaxCPUWorkers
	if req.Lane.Tier() == 0 && req.MinCPUWorkers > s.cfg.SyncMaxCPUWorkers {
		return req, fmt.Errorf("%w: tier-0 lane %s minCPU %d > sync max %d", ErrRequestExceedsBudget, req.Lane, req.MinCPUWorkers, s.cfg.SyncMaxCPUWorkers)
	}
	if req.MinCPUWorkers > maxPossibleCPU {
		return req, fmt.Errorf("%w: lane %s minCPU %d > max %d", ErrRequestExceedsBudget, req.Lane, req.MinCPUWorkers, maxPossibleCPU)
	}
	return req, nil
}

// TryAcquire attempts a non-blocking reservation for req.
func (s *ResourceScheduler) TryAcquire(req ResourceRequest) (*ResourceLease, bool) {
	if s == nil {
		return noopLease(req), true
	}
	norm, err := s.normalizeRequest(req)
	if err != nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false
	}
	lease, ok := s.tryGrantLocked(norm, 0)
	return lease, ok
}

// Acquire blocks until req can be granted within the scheduler's per-lane,
// memory, CPU, and tier-priority rules, or until ctx is canceled or Close runs.
func (s *ResourceScheduler) Acquire(ctx context.Context, req ResourceRequest) (*ResourceLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil {
		return noopLease(req), nil
	}
	norm, err := s.normalizeRequest(req)
	if err != nil {
		return nil, err
	}

	waitStart := time.Now()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrSchedulerClosed
	}
	if lease, ok := s.tryGrantLocked(norm, 0); ok {
		s.mu.Unlock()
		return lease, nil
	}

	if norm.Lane.Tier() == 0 {
		w := &tier0Waiter{
			req:       norm,
			waitStart: waitStart,
			wakeCh:    make(chan struct{}),
		}
		s.tier0Queue = append(s.tier0Queue, w)
		curWaiters := s.tier0Waiters.Add(1)
		s.metrics.tier0Waiters.Update(curWaiters)

		needsExternalPoll := s.cfg.SyncActive != nil
		var pollTimer *time.Timer
		defer func() {
			if pollTimer != nil {
				pollTimer.Stop()
			}
		}()

		for {
			s.mu.Unlock()
			if needsExternalPoll {
				if pollTimer == nil {
					pollTimer = time.NewTimer(s.cfg.PollInterval)
				} else {
					pollTimer.Reset(s.cfg.PollInterval)
				}
				select {
				case <-w.wakeCh:
					if !pollTimer.Stop() {
						select {
						case <-pollTimer.C:
						default:
						}
					}
					s.mu.Lock()
					if w.lease != nil {
						lease := w.lease
						s.mu.Unlock()
						return lease, nil
					}
					if w.closed || s.closed {
						s.mu.Unlock()
						return nil, ErrSchedulerClosed
					}
				case <-ctx.Done():
					s.mu.Lock()
					if w.lease != nil {
						lease := w.lease
						s.mu.Unlock()
						lease.Release()
						return nil, ctx.Err()
					}
					s.removeTier0WaiterLocked(w)
					s.dispatchTier0WaitersLocked()
					if len(s.tier0Queue) == 0 {
						s.broadcastLocked()
					}
					s.mu.Unlock()
					return nil, ctx.Err()
				case <-pollTimer.C:
					s.mu.Lock()
					if w.lease != nil {
						lease := w.lease
						s.mu.Unlock()
						return lease, nil
					}
					if w.closed || s.closed {
						s.mu.Unlock()
						return nil, ErrSchedulerClosed
					}
					s.dispatchTier0WaitersLocked()
					if w.lease != nil {
						if len(s.tier0Queue) == 0 {
							s.broadcastLocked()
						}
						lease := w.lease
						s.mu.Unlock()
						return lease, nil
					}
				}
			} else {
				select {
				case <-w.wakeCh:
					s.mu.Lock()
					if w.lease != nil {
						lease := w.lease
						s.mu.Unlock()
						return lease, nil
					}
					if w.closed || s.closed {
						s.mu.Unlock()
						return nil, ErrSchedulerClosed
					}
				case <-ctx.Done():
					s.mu.Lock()
					if w.lease != nil {
						lease := w.lease
						s.mu.Unlock()
						lease.Release()
						return nil, ctx.Err()
					}
					s.removeTier0WaiterLocked(w)
					s.dispatchTier0WaitersLocked()
					if len(s.tier0Queue) == 0 {
						s.broadcastLocked()
					}
					s.mu.Unlock()
					return nil, ctx.Err()
				}
			}
		}
	}

	// Tier-1 opportunistic waiter path.
	s.tier1Waiters++
	defer func() {
		s.mu.Lock()
		s.tier1Waiters--
		s.mu.Unlock()
	}()

	// External lock-free predicates (TipFence, external SyncActive,
	// HasTier0Backlog, BackpressureActive) can flip without calling
	// UpdateSyncActive/NotifyBudgetChanged. Arm a bounded fallback timer
	// whenever one of those predicates can affect this request's admission.
	needsExternalPoll := s.cfg.TipFence != nil || s.cfg.HasTier0Backlog != nil || s.cfg.BackpressureActive != nil || s.cfg.SyncActive != nil

	var pollTimer *time.Timer
	defer func() {
		if pollTimer != nil {
			pollTimer.Stop()
		}
	}()

	for {
		ch := s.waitCh
		s.mu.Unlock()

		if needsExternalPoll {
			if pollTimer == nil {
				pollTimer = time.NewTimer(s.cfg.PollInterval)
			} else {
				pollTimer.Reset(s.cfg.PollInterval)
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ch:
				if !pollTimer.Stop() {
					select {
					case <-pollTimer.C:
					default:
					}
				}
			case <-pollTimer.C:
			}
		} else {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ch:
			}
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, ErrSchedulerClosed
		}
		if lease, ok := s.tryGrantLocked(norm, time.Since(waitStart)); ok {
			s.mu.Unlock()
			return lease, nil
		}
	}
}

func (s *ResourceScheduler) removeTier0WaiterLocked(target *tier0Waiter) {
	for i, w := range s.tier0Queue {
		if w == target {
			copy(s.tier0Queue[i:], s.tier0Queue[i+1:])
			s.tier0Queue[len(s.tier0Queue)-1] = nil
			s.tier0Queue = s.tier0Queue[:len(s.tier0Queue)-1]
			cur := s.tier0Waiters.Add(-1)
			s.metrics.tier0Waiters.Update(cur)
			return
		}
	}
}

func (s *ResourceScheduler) tryGrantLocked(req ResourceRequest, waited time.Duration) (*ResourceLease, bool) {
	if req.Lane.Tier() == 0 && s.hasBudgetContendedTier0WaiterLocked() {
		return nil, false
	}
	return s.tryGrantDirectLocked(req, waited)
}

func (s *ResourceScheduler) tryGrantDirectLocked(req ResourceRequest, waited time.Duration) (*ResourceLease, bool) {
	if s.laneActive[req.Lane] {
		return nil, false
	}
	syncing := s.IsSyncActive()
	if req.Lane.Tier() > 0 {
		if s.tier1BlockedByDemand() {
			return nil, false
		}
		if syncing {
			if req.MemoryBytes > s.cfg.Tier1SyncMaxMemoryBytes {
				return nil, false
			}
			if req.MinCPUWorkers > s.cfg.Tier1SyncMaxCPUWorkers {
				return nil, false
			}
			if req.CPUWorkers > s.cfg.Tier1SyncMaxCPUWorkers {
				req.CPUWorkers = s.cfg.Tier1SyncMaxCPUWorkers
			}
		} else if s.cfg.TipFence != nil && s.cfg.TipFence.ShouldYield() {
			return nil, false
		}
	}
	if req.MemoryBytes > s.cfg.MaxMemoryBytes-s.usedMem {
		return nil, false
	}
	maxCPU := s.effectiveMaxCPU()
	availCPU := 0
	if maxCPU > s.usedCPU {
		availCPU = maxCPU - s.usedCPU
	}
	if availCPU < req.MinCPUWorkers {
		return nil, false
	}
	grantCPU := min(req.CPUWorkers, availCPU)
	if grantCPU < 1 {
		grantCPU = 1
	}

	s.laneActive[req.Lane] = true
	s.laneMem[req.Lane] = req.MemoryBytes
	s.laneCPU[req.Lane] = grantCPU
	s.laneAcq[req.Lane]++
	if waited > 0 {
		s.laneWaitNs[req.Lane] += waited.Nanoseconds()
	}
	s.usedMem += req.MemoryBytes
	s.usedCPU += grantCPU
	s.publishMetricsLocked()

	return &ResourceLease{
		sched:      s,
		lane:       req.Lane,
		memBytes:   req.MemoryBytes,
		cpuWorkers: grantCPU,
		acquiredAt: time.Now(),
	}, true
}

func (s *ResourceScheduler) releaseLease(l *ResourceLease) {
	held := max(time.Duration(0), time.Since(l.acquiredAt))
	s.mu.Lock()
	if s.laneActive[l.lane] {
		s.laneActive[l.lane] = false
		s.laneMem[l.lane] = 0
		s.laneCPU[l.lane] = 0
		s.laneHoldNs[l.lane] += held.Nanoseconds()
		if s.usedMem >= l.memBytes {
			s.usedMem -= l.memBytes
		} else {
			s.usedMem = 0
		}
		if s.usedCPU >= l.cpuWorkers {
			s.usedCPU -= l.cpuWorkers
		} else {
			s.usedCPU = 0
		}
		s.dispatchTier0WaitersLocked()
		s.broadcastLocked()
		s.publishMetricsLocked()
	}
	s.mu.Unlock()
}

func (s *ResourceScheduler) publishMetricsLocked() {
	s.metrics.memUsed.Update(saturatingInt64(s.usedMem))
	s.metrics.memLimit.Update(saturatingInt64(s.cfg.MaxMemoryBytes))
	s.metrics.cpuUsed.Update(int64(s.usedCPU))
	s.metrics.cpuLimit.Update(int64(s.effectiveMaxCPU()))
	s.metrics.tier0Waiters.Update(s.tier0Waiters.Load())
	s.metrics.tier1Yields.Update(saturatingInt64(s.tier1Yields.Load()))
	for id := LaneID(0); id < laneCount; id++ {
		lm := s.metrics.lanes[id]
		if s.laneActive[id] {
			lm.active.Update(1)
		} else {
			lm.active.Update(0)
		}
		lm.acquisitions.Update(saturatingInt64(s.laneAcq[id]))
		lm.waitNs.Update(s.laneWaitNs[id])
		lm.holdNs.Update(s.laneHoldNs[id])
	}
}

// Stats returns a consistent point-in-time diagnostic snapshot.
func (s *ResourceScheduler) Stats() SchedulerStats {
	if s == nil {
		return SchedulerStats{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := SchedulerStats{
		SyncActive:       s.IsSyncActive(),
		Closed:           s.closed,
		MemoryUsedBytes:  s.usedMem,
		MemoryLimitBytes: s.cfg.MaxMemoryBytes,
		CPUUsed:          s.usedCPU,
		CPULimit:         s.effectiveMaxCPU(),
		Tier0Waiters:     s.tier0Waiters.Load(),
		Tier1Yields:      s.tier1Yields.Load(),
	}
	for id := LaneID(0); id < laneCount; id++ {
		out.Lanes[id] = LaneStats{
			Active:       s.laneActive[id],
			MemoryBytes:  s.laneMem[id],
			CPUWorkers:   s.laneCPU[id],
			Acquisitions: s.laneAcq[id],
			WaitDuration: time.Duration(s.laneWaitNs[id]),
			HoldDuration: time.Duration(s.laneHoldNs[id]),
		}
	}
	return out
}

// ResourceLease represents an active reservation owned by one lane worker.
// Callers must invoke Release() (idempotent) when finished.
type ResourceLease struct {
	sched        *ResourceScheduler
	lane         LaneID
	memBytes     uint64
	cpuWorkers   int
	acquiredAt   time.Time
	once         sync.Once
	released     atomic.Bool
	yieldCounted atomic.Bool
}

func noopLease(req ResourceRequest) *ResourceLease {
	cpu := req.CPUWorkers
	if cpu <= 0 {
		cpu = 1
	}
	return &ResourceLease{
		lane:       req.Lane,
		memBytes:   req.MemoryBytes,
		cpuWorkers: cpu,
		acquiredAt: time.Now(),
	}
}

// Lane returns the LaneID owned by this lease.
func (l *ResourceLease) Lane() LaneID {
	if l == nil {
		return LaneStateHistory
	}
	return l.lane
}

// MemoryBytes returns the RAM bytes reserved by this lease.
func (l *ResourceLease) MemoryBytes() uint64 {
	if l == nil {
		return 0
	}
	return l.memBytes
}

// CPUWorkers returns the granted worker concurrency for this lease.
func (l *ResourceLease) CPUWorkers() int {
	if l == nil {
		return 1
	}
	return l.cpuWorkers
}

// ShouldYield reports whether the holder should cooperatively pause or release
// its lease between work chunks.
//
// Tier-0 lanes ALWAYS return false (100% duty drain, zero starvation).
// Tier-1 lanes return true when:
//   - any Tier-0 waiter is blocked on budget, OR
//   - BackpressureActive() is true, OR
//   - HasTier0Backlog() is true, OR
//   - !SyncActive() && TipFence != nil && TipFence.ShouldYield().
func (l *ResourceLease) ShouldYield() bool {
	if l == nil || l.sched == nil || l.lane.Tier() == 0 || l.released.Load() {
		return false
	}
	s := l.sched
	if s.tier1BlockedByDemand() {
		l.recordTier1Yield()
		return true
	}
	if !s.IsSyncActive() && s.cfg.TipFence != nil && s.cfg.TipFence.ShouldYield() {
		l.recordTier1Yield()
		return true
	}
	return false
}

// YieldIfNeeded handles cooperative yielding between Tier-1 work chunks.
//   - Tier-0 lanes never yield (returns ctx.Err() only).
//   - Tier-1 lanes return ErrTier1Preempted immediately when Tier-0 needs
//     resources or backpressure is active, so the caller can checkpoint and
//     release its lease.
//   - During idle live-tip operation (!SyncActive), Tier-1 pauses briefly via
//     TipFence.YieldForForeground(ctx) and returns nil when the block finishes.
func (l *ResourceLease) YieldIfNeeded(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if l == nil || l.sched == nil || l.lane.Tier() == 0 || l.released.Load() {
		return nil
	}
	s := l.sched
	if s.tier1BlockedByDemand() {
		l.recordTier1Yield()
		return ErrTier1Preempted
	}
	if !s.IsSyncActive() && s.cfg.TipFence != nil && s.cfg.TipFence.ShouldYield() {
		l.recordTier1Yield()
		if err := s.cfg.TipFence.YieldForForeground(ctx); err != nil {
			return err
		}
		if s.tier1BlockedByDemand() {
			l.recordTier1Yield()
			return ErrTier1Preempted
		}
	}
	return nil
}

func (l *ResourceLease) recordTier1Yield() {
	if l.yieldCounted.CompareAndSwap(false, true) {
		total := l.sched.tier1Yields.Add(1)
		l.sched.metrics.tier1Yields.Update(saturatingInt64(total))
	}
}

// Release returns the lane slot, RAM bytes, and CPU worker tokens to the
// scheduler. Safe to call multiple times or on a nil lease.
func (l *ResourceLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.released.Store(true)
		if l.sched != nil {
			l.sched.releaseLease(l)
		}
	})
}

func saturatingInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}
