package sync

import (
	"math"
	"sync"
	"time"
)

const maxTrackedSchedulerPeers = 2048

// PeerMetricsSnapshot reports a point-in-time view of one peer's EWMA delivery
// telemetry, p95 RTT estimate, remote-queue depth, and penalty state.
type PeerMetricsSnapshot struct {
	BytesPerSec     float64
	EWMARTT         time.Duration
	RTTVar          time.Duration
	P95RTT          time.Duration
	RTTSamples      uint64
	BWSamples       uint64
	VerifiedBlocks  uint64
	VerifiedBytes   uint64
	InFlightBatches int
	TimeoutStreak   int
	StragglerStreak int
	InvalidBlocks   int
	CooldownUntil   time.Time
	LastUpdated     time.Time
}

type peerScheduleEntry struct {
	bytesPerSec     float64
	ewmaRTT         time.Duration
	rttVar          time.Duration
	seededRTT       time.Duration
	rttSamples      uint64
	bwSamples       uint64
	verifiedBlocks  uint64
	verifiedBytes   uint64
	inFlightBatches int
	residualUntil   time.Time
	timeoutStreak   int
	stragglerStreak int
	invalidBlocks   int
	cooldownUntil   time.Time
	lastUpdated     time.Time
}

// PeerScheduler tracks per-peer EWMA verified delivery throughput, RTT / RTT
// variance (`p95RTT = ewmaRTT + 2*rttVar`), remote-queue batch occupancy, and
// timeout/straggler cooldown penalties for bulk block sync.
//
// Lock discipline: PeerScheduler.mu is a strict leaf lock. No method invokes
// external callbacks or acquires external locks while holding mu.
type PeerScheduler struct {
	mu    sync.RWMutex
	peers map[string]*peerScheduleEntry
}

// NewPeerScheduler constructs an initialized bulk-sync peer scheduler.
func NewPeerScheduler() *PeerScheduler {
	return &PeerScheduler{
		peers: make(map[string]*peerScheduleEntry),
	}
}

func clampDuration(d, lo, hi time.Duration) time.Duration {
	if d < lo {
		return lo
	}
	if hi > 0 && d > hi {
		return hi
	}
	return d
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

func (e *peerScheduleEntry) batchesAt(now time.Time) int {
	if !e.residualUntil.IsZero() && !now.Before(e.residualUntil) {
		return 0
	}
	return e.inFlightBatches
}

func (s *PeerScheduler) getOrCreateLocked(peerID string, now time.Time) *peerScheduleEntry {
	if s.peers == nil {
		s.peers = make(map[string]*peerScheduleEntry)
	}
	if e, ok := s.peers[peerID]; ok {
		return e
	}
	if len(s.peers) >= maxTrackedSchedulerPeers {
		var victimID string
		var victimAt time.Time
		first := true
		for id, e := range s.peers {
			if e.batchesAt(now) > 0 {
				continue
			}
			if first || e.lastUpdated.Before(victimAt) {
				victimID = id
				victimAt = e.lastUpdated
				first = false
			}
		}
		if !first {
			delete(s.peers, victimID)
		}
	}
	e := &peerScheduleEntry{
		bytesPerSec: DefaultPeerBytesPerSec,
		ewmaRTT:     DefaultPeerRTT,
		rttVar:      DefaultPeerRTTVar,
		lastUpdated: now,
	}
	s.peers[peerID] = e
	return e
}

// SeedRTT sets a cold-start RTT hint (e.g. from P2P ping/pong latency) when no
// sync RTT samples have been observed for peerID yet.
func (s *PeerScheduler) SeedRTT(peerID string, rtt time.Duration, now time.Time) {
	if s == nil || peerID == "" || rtt <= 0 {
		return
	}
	clamped := clampDuration(rtt, MinPeerRTT, MaxPeerRTTSample)
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getOrCreateLocked(peerID, now)
	e.seededRTT = clamped
	if e.rttSamples == 0 {
		e.ewmaRTT = clamped
		e.rttVar = max(clamped/2, MinPeerRTT)
		if !now.IsZero() {
			e.lastUpdated = now
		}
	}
}

// RecordRTT folds a measured sync response RTT sample into ewmaRTT and rttVar
// using alpha = SchedulerEWMAAlpha (0.25).
func (s *PeerScheduler) RecordRTT(peerID string, sampleRTT time.Duration, now time.Time) {
	if s == nil || peerID == "" {
		return
	}
	sample := clampDuration(sampleRTT, MinPeerRTT, MaxPeerRTTSample)
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getOrCreateLocked(peerID, now)
	if e.rttSamples == 0 {
		e.ewmaRTT = sample
		e.rttVar = max(sample/2, MinPeerRTT)
	} else {
		diff := absDuration(sample - e.ewmaRTT)
		e.rttVar = max(time.Duration((1.0-SchedulerEWMAAlpha)*float64(e.rttVar)+SchedulerEWMAAlpha*float64(diff)), MinPeerRTT)
		e.ewmaRTT = max(time.Duration((1.0-SchedulerEWMAAlpha)*float64(e.ewmaRTT)+SchedulerEWMAAlpha*float64(sample)), MinPeerRTT)
	}
	e.rttSamples++
	if !now.IsZero() {
		e.lastUpdated = now
	}
}

// RecordVerifiedDelivery updates EWMA verified delivery throughput (alpha = 0.25)
// and clears consecutive timeout/straggler streaks once blocks from peerID pass
// block ID, header, and parent-hash continuity verification.
func (s *PeerScheduler) RecordVerifiedDelivery(peerID string, verifiedBytes int64, verifiedBlocks int, elapsed time.Duration, now time.Time) {
	if s == nil || peerID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getOrCreateLocked(peerID, now)
	if verifiedBlocks <= 0 || verifiedBytes <= 0 {
		return
	}
	if e.invalidBlocks > 0 {
		e.invalidBlocks--
	}
	e.timeoutStreak = 0
	e.stragglerStreak = 0
	e.cooldownUntil = time.Time{}
	if verifiedBlocks > 0 {
		e.verifiedBlocks += uint64(verifiedBlocks)
	}
	if verifiedBytes > 0 {
		e.verifiedBytes += uint64(verifiedBytes)
		dur := max(elapsed, MinPeerRTT)
		instBW := float64(verifiedBytes) / dur.Seconds()
		if math.IsNaN(instBW) || math.IsInf(instBW, 0) || instBW < MinPeerBytesPerSec {
			instBW = MinPeerBytesPerSec
		}
		if e.bwSamples == 0 {
			e.bytesPerSec = instBW
		} else {
			e.bytesPerSec = max((1.0-SchedulerEWMAAlpha)*e.bytesPerSec+SchedulerEWMAAlpha*instBW, MinPeerBytesPerSec)
		}
		e.bwSamples++
	}
	if !now.IsZero() {
		e.lastUpdated = now
	}
}

// RecordTimeout records a sync fetch/inventory timeout for peerID, advancing its
// timeout streak, extending its cooldown penalty window, and decaying throughput.
func (s *PeerScheduler) RecordTimeout(peerID string, cooldown time.Duration, now time.Time) {
	if s == nil || peerID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getOrCreateLocked(peerID, now)
	e.timeoutStreak++
	e.bytesPerSec = max((1.0-SchedulerEWMAAlpha)*e.bytesPerSec, MinPeerBytesPerSec)
	if cooldown > 0 && !now.IsZero() {
		until := now.Add(cooldown)
		if until.After(e.cooldownUntil) {
			e.cooldownUntil = until
		}
	}
	if !now.IsZero() {
		e.lastUpdated = now
	}
}

// RecordStraggler records that peerID stalled or trickled past its head-of-line
// hedge threshold, folding any sluggish partial byte rate into bytesPerSec and
// bumping its straggler penalty until a verified batch completes.
func (s *PeerScheduler) RecordStraggler(peerID string, elapsed time.Duration, deliveredBytes int64, now time.Time) {
	if s == nil || peerID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getOrCreateLocked(peerID, now)
	e.stragglerStreak++
	instBW := MinPeerBytesPerSec
	if deliveredBytes > 0 && elapsed > 0 {
		dur := max(elapsed, MinPeerRTT)
		instBW = max(float64(deliveredBytes)/dur.Seconds(), MinPeerBytesPerSec)
	}
	if e.bwSamples == 0 {
		e.bytesPerSec = instBW
	} else {
		e.bytesPerSec = max((1.0-SchedulerEWMAAlpha)*e.bytesPerSec+SchedulerEWMAAlpha*instBW, MinPeerBytesPerSec)
	}
	e.bwSamples++
	if !now.IsZero() {
		e.lastUpdated = now
	}
}

// RecordInvalidBlock heavily penalizes a peer that delivered an invalid block.
func (s *PeerScheduler) RecordInvalidBlock(peerID string, now time.Time) {
	if s == nil || peerID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.getOrCreateLocked(peerID, now)
	e.invalidBlocks++
	e.timeoutStreak += 2
	e.bytesPerSec = MinPeerBytesPerSec
	if !now.IsZero() {
		until := now.Add(SchedulerTimeoutPenaltyMax)
		if until.After(e.cooldownUntil) {
			e.cooldownUntil = until
		}
		e.lastUpdated = now
	}
}

// SetInFlightBatches sets the tracked remote-queue batch count for peerID.
func (s *PeerScheduler) SetInFlightBatches(peerID string, batches int) {
	s.SetInFlightUntil(peerID, batches, time.Time{})
}

// SetInFlightUntil expires residual remote work without a per-peer timer.
// A zero deadline represents active work with explicit receipt settlement.
func (s *PeerScheduler) SetInFlightUntil(peerID string, batches int, until time.Time) {
	if s == nil || peerID == "" {
		return
	}
	if batches < 0 {
		batches = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.peers[peerID]
	if !ok {
		if batches == 0 {
			return
		}
		e = s.getOrCreateLocked(peerID, time.Now())
	}
	e.residualUntil = until
	e.inFlightBatches = batches
}

// ClearAllInFlight resets tracked in-flight batch counts across all peers when
// a sync session resets or finishes.
func (s *PeerScheduler) ClearAllInFlight() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.peers {
		e.inFlightBatches = 0
	}
}

// InFlightBatches returns the currently tracked remote-queue batch count for peerID.
func (s *PeerScheduler) InFlightBatches(peerID string) int {
	if s == nil || peerID == "" {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if e, ok := s.peers[peerID]; ok {
		return e.batchesAt(time.Now())
	}
	return 0
}

// HasPenaltyStreak reports whether peerID currently carries an unrecovered
// timeout, straggler, invalid-block, or cooldown penalty.
func (s *PeerScheduler) HasPenaltyStreak(peerID string, now time.Time) bool {
	if s == nil || peerID == "" {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.peers[peerID]
	if !ok {
		return false
	}
	if e.timeoutStreak > 0 || e.stragglerStreak > 0 || e.invalidBlocks > 0 {
		return true
	}
	return !now.IsZero() && !e.cooldownUntil.IsZero() && now.Before(e.cooldownUntil)
}

func resolveRTTAndBW(e *peerScheduleEntry, seedRTT time.Duration) (ewmaRTT, rttVar, p95RTT time.Duration, bw float64) {
	ewmaRTT = DefaultPeerRTT
	rttVar = DefaultPeerRTTVar
	bw = DefaultPeerBytesPerSec
	if e != nil {
		bw = max(e.bytesPerSec, MinPeerBytesPerSec)
		if e.rttSamples > 0 {
			ewmaRTT = max(e.ewmaRTT, MinPeerRTT)
			rttVar = max(e.rttVar, MinPeerRTT)
		} else if e.seededRTT > 0 {
			ewmaRTT = max(e.seededRTT, MinPeerRTT)
			rttVar = max(ewmaRTT/2, MinPeerRTT)
		} else if seedRTT > 0 {
			clamped := clampDuration(seedRTT, MinPeerRTT, MaxPeerRTTSample)
			ewmaRTT = clamped
			rttVar = max(clamped/2, MinPeerRTT)
		}
	} else if seedRTT > 0 {
		clamped := clampDuration(seedRTT, MinPeerRTT, MaxPeerRTTSample)
		ewmaRTT = clamped
		rttVar = max(clamped/2, MinPeerRTT)
	}
	p95RTT = max(ewmaRTT+2*rttVar, MinPeerRTT)
	return ewmaRTT, rttVar, p95RTT, bw
}

func computePenalty(e *peerScheduleEntry, now time.Time) time.Duration {
	if e == nil {
		return 0
	}
	var penalty time.Duration
	if e.timeoutStreak > 0 {
		shift := min(e.timeoutStreak-1, 4)
		streakPen := min(SchedulerTimeoutPenaltyBase*time.Duration(1<<shift), SchedulerTimeoutPenaltyMax)
		penalty += streakPen
	}
	if e.stragglerStreak > 0 {
		stragPen := min(min(time.Duration(e.stragglerStreak), SchedulerTimeoutPenaltyMax/SchedulerStragglerPenaltyStep+1)*SchedulerStragglerPenaltyStep, SchedulerTimeoutPenaltyMax/2)
		penalty += stragPen
	}
	if e.invalidBlocks > 0 {
		penalty += SchedulerTimeoutPenaltyMax
	}
	if !now.IsZero() && !e.cooldownUntil.IsZero() && now.Before(e.cooldownUntil) {
		penalty += min(e.cooldownUntil.Sub(now), math.MaxInt64-penalty)
	}
	return penalty
}

// P95RTT returns ewmaRTT + 2*rttVar for peerID (falling back to cold-start priors).
func (s *PeerScheduler) P95RTT(peerID string) time.Duration {
	return s.P95RTTWithSeed(peerID, 0)
}

// P95RTTWithSeed returns ewmaRTT + 2*rttVar for peerID, using seedRTT only when
// no sync RTT observations have been recorded yet.
func (s *PeerScheduler) P95RTTWithSeed(peerID string, seedRTT time.Duration) time.Duration {
	if s == nil {
		_, _, p95, _ := resolveRTTAndBW(nil, seedRTT)
		return p95
	}
	s.mu.RLock()
	e := s.peers[peerID]
	_, _, p95, _ := resolveRTTAndBW(e, seedRTT)
	s.mu.RUnlock()
	return p95
}

// HedgeDelay computes clamp(1.25 * peerP95RTT, 600ms, 3s) for peerID.
func (s *PeerScheduler) HedgeDelay(peerID string) time.Duration {
	return s.HedgeDelayWithSeed(peerID, 0)
}

// HedgeDelayWithSeed computes clamp(1.25 * peerP95RTT, 600ms, 3s) with an
// optional cold-start latency hint.
func (s *PeerScheduler) HedgeDelayWithSeed(peerID string, seedRTT time.Duration) time.Duration {
	p95 := s.P95RTTWithSeed(peerID, seedRTT)
	scaled := time.Duration(SyncHedgeRTTMultiplier * float64(p95))
	return clampDuration(scaled, MinSyncHedgeDelay, MaxSyncHedgeDelay)
}

// HardHedgeDelay returns the non-extendable head-of-line completion cap for
// peerID so a sluggish peer trickling 1 block at a time cannot postpone
// straggler hedging indefinitely.
func (s *PeerScheduler) HardHedgeDelay(peerID string, seedRTT time.Duration) time.Duration {
	hedgeAfter := s.HedgeDelayWithSeed(peerID, seedRTT)
	return clampDuration(2*hedgeAfter, MinSyncHedgeDelay, MaxSyncHedgeDelay)
}

// ExpectedCompletion returns the remote-queue-aware expected completion time:
//
//	rtt + (1 + inFlightBatches) * max(0.5*rtt, targetBytes/bw) + timeoutPenalty
//
// where rtt = p95RTT = ewmaRTT + 2*rttVar. Passing inFlightBatches < 0 uses the
// scheduler's tracked remote-queue batch count for peerID.
func (s *PeerScheduler) ExpectedCompletion(peerID string, targetBytes int64, inFlightBatches int) time.Duration {
	return s.ExpectedCompletionAt(peerID, targetBytes, inFlightBatches, 0, time.Now())
}

// ExpectedCompletionAt evaluates ExpectedCompletion at an explicit timestamp
// and optional cold-start RTT seed.
func (s *PeerScheduler) ExpectedCompletionAt(peerID string, targetBytes int64, inFlightBatches int, seedRTT time.Duration, now time.Time) time.Duration {
	if targetBytes < 0 {
		targetBytes = 0
	}
	var (
		p95      time.Duration
		bw       float64
		inFlight int
		penalty  time.Duration
	)
	if s == nil {
		_, _, p95, bw = resolveRTTAndBW(nil, seedRTT)
		inFlight = max(inFlightBatches, 0)
	} else {
		s.mu.RLock()
		e := s.peers[peerID]
		_, _, p95, bw = resolveRTTAndBW(e, seedRTT)
		if inFlightBatches < 0 {
			if e != nil {
				inFlight = max(e.batchesAt(now), 0)
			}
		} else {
			inFlight = inFlightBatches
		}
		penalty = computePenalty(e, now)
		s.mu.RUnlock()
	}

	ns := float64(targetBytes) / bw * float64(time.Second)
	if ns >= math.MaxInt64 || penalty >= math.MaxInt64-p95 {
		return math.MaxInt64
	}
	perBatch := max(p95/2, time.Duration(ns))
	if uint64(inFlight) >= uint64((math.MaxInt64-penalty-p95)/perBatch) {
		return math.MaxInt64
	}
	return p95 + (1+time.Duration(inFlight))*perBatch + penalty
}

// Snapshot returns a copy of peerID's current scheduler metrics (or cold-start
// priors when peerID has not been observed yet).
func (s *PeerScheduler) Snapshot(peerID string) PeerMetricsSnapshot {
	if s == nil {
		ewma, rttVar, p95, bw := resolveRTTAndBW(nil, 0)
		return PeerMetricsSnapshot{
			BytesPerSec: bw,
			EWMARTT:     ewma,
			RTTVar:      rttVar,
			P95RTT:      p95,
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	e := s.peers[peerID]
	ewma, rttVar, p95, bw := resolveRTTAndBW(e, 0)
	snap := PeerMetricsSnapshot{
		BytesPerSec: bw,
		EWMARTT:     ewma,
		RTTVar:      rttVar,
		P95RTT:      p95,
	}
	if e != nil {
		snap.RTTSamples = e.rttSamples
		snap.BWSamples = e.bwSamples
		snap.VerifiedBlocks = e.verifiedBlocks
		snap.VerifiedBytes = e.verifiedBytes
		snap.InFlightBatches = e.batchesAt(time.Now())
		snap.TimeoutStreak = e.timeoutStreak
		snap.StragglerStreak = e.stragglerStreak
		snap.InvalidBlocks = e.invalidBlocks
		snap.CooldownUntil = e.cooldownUntil
		snap.LastUpdated = e.lastUpdated
	}
	return snap
}
