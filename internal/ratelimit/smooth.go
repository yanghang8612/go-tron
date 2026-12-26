package ratelimit

import (
	"container/list"
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// smoothRateLimiter implements Guava RateLimiter.SmoothBursty semantics
// (maxBurstSeconds = 1.0) without external dependencies.
//
// In Guava SmoothBursty:
//   - stableInterval = 1s / qps
//   - maxPermits = qps (up to 1 second of unused permits stored)
//   - initial storedPermits = 0, nextFreeTicket = createdAt
//   - TryAcquire succeeds iff nextFreeTicket <= now (no wait required)
//   - Acquire reserves the next ticket (possibly advancing nextFreeTicket into
//     the future) and waits until that ticket matures (or ctx cancels).
type smoothRateLimiter struct {
	mu               sync.Mutex
	nowFn            func() time.Time
	stableIntervalNs float64
	maxPermits       float64
	storedPermits    float64
	nextFreeTicket   time.Time
}

func newSmoothRateLimiter(qps float64, nowFn func() time.Time) *smoothRateLimiter {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &smoothRateLimiter{
		nowFn:            nowFn,
		stableIntervalNs: float64(time.Second) / qps,
		maxPermits:       qps,
		storedPermits:    0,
		nextFreeTicket:   nowFn(),
	}
}

func (l *smoothRateLimiter) resyncLocked(now time.Time) {
	if now.After(l.nextFreeTicket) {
		newPermits := float64(now.Sub(l.nextFreeTicket)) / l.stableIntervalNs
		l.storedPermits = math.Min(l.maxPermits, l.storedPermits+newPermits)
		l.nextFreeTicket = now
	}
}

func (l *smoothRateLimiter) reserveOneLocked(now time.Time) (momentAvailable time.Time, waitAdded time.Duration) {
	l.resyncLocked(now)
	momentAvailable = l.nextFreeTicket
	storedToSpend := math.Min(1.0, l.storedPermits)
	freshPermits := 1.0 - storedToSpend
	l.storedPermits -= storedToSpend
	if freshPermits > 0 {
		rawNs := math.Ceil(freshPermits * l.stableIntervalNs)
		if math.IsNaN(rawNs) || math.IsInf(rawNs, 0) || rawNs >= float64(math.MaxInt64) {
			waitAdded = time.Duration(math.MaxInt64 / 2)
		} else if rawNs > 0 {
			waitAdded = time.Duration(rawNs)
		}
		l.nextFreeTicket = l.nextFreeTicket.Add(waitAdded)
	}
	return momentAvailable, waitAdded
}

// TryAcquire consumes a permit immediately if one is available without waiting.
func (l *smoothRateLimiter) TryAcquire() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.nowFn()
	if l.nextFreeTicket.After(now) {
		return false
	}
	l.reserveOneLocked(now)
	return true
}

// Acquire blocks until a permit is available or ctx is cancelled, bounded by
// maxWait (> 0). Rejects immediately without advancing nextFreeTicket whenever
// the required wait would exceed maxWait or ctx.Deadline(), and refunds unused
// future reservation time if ctx is cancelled mid-wait.
func (l *smoothRateLimiter) Acquire(ctx context.Context, maxWait time.Duration) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}

	l.mu.Lock()
	now := l.nowFn()
	l.resyncLocked(now)

	var (
		effectiveDeadline time.Time
		hasDeadline       bool
	)
	if maxWait > 0 {
		effectiveDeadline = now.Add(maxWait)
		hasDeadline = true
	}
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			if !hasDeadline || deadline.Before(effectiveDeadline) {
				effectiveDeadline = deadline
				hasDeadline = true
			}
		}
	}
	if hasDeadline && l.nextFreeTicket.After(effectiveDeadline) {
		// Reject before reserving so bursts or aborted clients cannot push
		// nextFreeTicket arbitrarily far into the future.
		l.mu.Unlock()
		return false
	}
	momentAvailable, waitAdded := l.reserveOneLocked(now)
	l.mu.Unlock()

	wait := momentAvailable.Sub(now)
	if wait <= 0 {
		return true
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	if ctx == nil {
		<-timer.C
		return true
	}
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		// Refund unused future reservation time only when this caller still owns
		// the tail reservation (no later waiter has already locked in a fixed
		// timer slot past momentAvailable). Rewinding nextFreeTicket across active
		// later waiters would double-book their future timer slots.
		if waitAdded > 0 {
			l.mu.Lock()
			refundNow := l.nowFn()
			tailEnd := momentAvailable.Add(waitAdded)
			if l.nextFreeTicket.Equal(tailEnd) && l.nextFreeTicket.After(refundNow) {
				rewound := momentAvailable
				if rewound.Before(refundNow) {
					rewound = refundNow
				}
				l.nextFreeTicket = rewound
			}
			l.mu.Unlock()
		}
		return false
	}
}

// ipLimiterCache is a bounded LRU + expire-after-write cache of per-IP
// smoothRateLimiters, mirroring Guava CacheBuilder.maximumSize(...).expireAfterWrite(...).
// front caches an immutable pointer to the MRU (lru.Front()) entry so repeated
// requests from the hottest IP (e.g., loopback, reverse proxy, or burst traffic)
// skip mu completely while preserving 100% exact LRU ordering.
type ipLimiterCache struct {
	mu      sync.Mutex
	maxSize int
	ttl     time.Duration
	qps     float64
	nowFn   func() time.Time

	front atomic.Pointer[ipCacheEntry]

	entries map[string]*list.Element
	lru     *list.List // front = most recently used
}

type ipCacheEntry struct {
	ip        string
	limiter   *smoothRateLimiter
	createdAt time.Time
}

func newIPLimiterCache(maxSize int, ttl time.Duration, qps float64, nowFn func() time.Time) *ipLimiterCache {
	if maxSize <= 0 {
		maxSize = DefaultGlobalIPCacheMaxSize
	}
	if ttl <= 0 {
		ttl = DefaultGlobalIPCacheTTL
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &ipLimiterCache{
		maxSize: maxSize,
		ttl:     ttl,
		qps:     qps,
		nowFn:   nowFn,
		entries: make(map[string]*list.Element),
		lru:     list.New(),
	}
}

// getOrCreate atomically returns the active limiter for ip, creating a new one
// if absent or expired after write.
func (c *ipLimiterCache) getOrCreate(ip string) *smoothRateLimiter {
	if ent := c.front.Load(); ent != nil && ent.ip == ip {
		if c.nowFn().Sub(ent.createdAt) < c.ttl {
			return ent.limiter
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	if elem, ok := c.entries[ip]; ok {
		ent := elem.Value.(*ipCacheEntry)
		if now.Sub(ent.createdAt) < c.ttl {
			c.lru.MoveToFront(elem)
			c.front.Store(ent)
			return ent.limiter
		}
		// Expired after write: publish a fresh immutable entry and refresh LRU.
		fresh := &ipCacheEntry{
			ip:        ip,
			limiter:   newSmoothRateLimiter(c.qps, c.nowFn),
			createdAt: now,
		}
		elem.Value = fresh
		c.lru.MoveToFront(elem)
		c.front.Store(fresh)
		return fresh.limiter
	}

	// Evict least-recently-used entries if at capacity.
	for c.lru.Len() >= c.maxSize {
		back := c.lru.Back()
		if back == nil {
			break
		}
		evicted := back.Value.(*ipCacheEntry)
		c.lru.Remove(back)
		delete(c.entries, evicted.ip)
	}

	ent := &ipCacheEntry{
		ip:        ip,
		limiter:   newSmoothRateLimiter(c.qps, c.nowFn),
		createdAt: now,
	}
	elem := c.lru.PushFront(ent)
	c.entries[ip] = elem
	c.front.Store(ent)
	return ent.limiter
}

func (c *ipLimiterCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
