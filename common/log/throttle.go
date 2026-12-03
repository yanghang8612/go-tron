package log

import (
	"sync"
	"time"
)

// Periodic provides an Erigon-style logEvery helper for throttling periodic
// progress logs inside tight loops without allocating a background goroutine.
// It preserves Go's monotonic clock reading on time.Time values so backward
// NTP adjustments cannot suppress emissions.
type Periodic struct {
	mu       sync.Mutex
	interval time.Duration
	last     time.Time
}

// Every creates a Periodic gate that fires at most once per interval.
func Every(interval time.Duration) *Periodic {
	return &Periodic{interval: interval}
}

// Due reports whether interval has elapsed since the previous Due==true call
// (or since creation if first call) and advances the timestamp atomically.
func (p *Periodic) Due(now time.Time) bool {
	if p == nil || p.interval <= 0 {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.last.IsZero() && now.Sub(p.last) < p.interval {
		return false
	}
	p.last = now
	return true
}

// Reset clears the last-emitted timestamp.
func (p *Periodic) Reset() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.last = time.Time{}
	p.mu.Unlock()
}

// IntervalLimiter is a thread-safe rate limiter for warning/error logs that
// counts suppressed occurrences between emissions using monotonic time.
type IntervalLimiter struct {
	mu         sync.Mutex
	interval   time.Duration
	last       time.Time
	suppressed uint64
}

// NewIntervalLimiter returns a limiter allowing at most one emission per interval.
func NewIntervalLimiter(interval time.Duration) *IntervalLimiter {
	return &IntervalLimiter{interval: interval}
}

// Allow reports whether a log should be emitted at now. When true, suppressed
// holds the exact number of skipped occurrences since the previous emission.
func (l *IntervalLimiter) Allow(now time.Time) (emit bool, suppressed uint64) {
	if l == nil || l.interval <= 0 {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.last.IsZero() && now.Sub(l.last) < l.interval {
		l.suppressed++
		return false, 0
	}
	sup := l.suppressed
	l.suppressed = 0
	l.last = now
	return true, sup
}

// DegradationEvent describes a state transition in DegradationTracker.
type DegradationEvent int

const (
	DegradationNone DegradationEvent = iota
	DegradationEntered
	DegradationSummary
	DegradationRecovered
)

// DegradationDecision captures a stateful enter / summary / recover observation.
type DegradationDecision struct {
	Event      DegradationEvent
	Count      uint64
	Suppressed uint64
	Duration   time.Duration
}

// DegradationTracker implements the recurring enter -> periodic summary ->
// recovery logging pattern used across sync stalls, DB write stalls, and pools.
type DegradationTracker struct {
	mu              sync.Mutex
	summaryInterval time.Duration
	active          bool
	started         time.Time
	lastSummary     time.Time
	count           uint64
	reportedCount   uint64
}

// NewDegradationTracker creates a tracker with the given continuation summary interval.
func NewDegradationTracker(summaryInterval time.Duration) *DegradationTracker {
	return &DegradationTracker{summaryInterval: summaryInterval}
}

// ObserveDegraded records an unhealthy sample at now.
func (t *DegradationTracker) ObserveDegraded(now time.Time) DegradationDecision {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.active {
		t.active = true
		t.started = now
		t.lastSummary = now
		t.count = 1
		t.reportedCount = 1
		return DegradationDecision{Event: DegradationEntered, Count: 1}
	}
	t.count++
	if t.summaryInterval > 0 && now.Sub(t.lastSummary) >= t.summaryInterval {
		suppressed := t.count - t.reportedCount - 1
		t.lastSummary = now
		t.reportedCount = t.count
		return DegradationDecision{
			Event:      DegradationSummary,
			Count:      t.count,
			Suppressed: suppressed,
			Duration:   now.Sub(t.started),
		}
	}
	return DegradationDecision{Event: DegradationNone, Count: t.count}
}

// ObserveHealthy marks the condition recovered if it was previously active.
func (t *DegradationTracker) ObserveHealthy(now time.Time) DegradationDecision {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.active {
		return DegradationDecision{Event: DegradationNone}
	}
	dec := DegradationDecision{
		Event:      DegradationRecovered,
		Count:      t.count,
		Suppressed: t.count - t.reportedCount,
		Duration:   now.Sub(t.started),
	}
	t.active = false
	t.started = time.Time{}
	t.lastSummary = time.Time{}
	t.count = 0
	t.reportedCount = 0
	return dec
}
