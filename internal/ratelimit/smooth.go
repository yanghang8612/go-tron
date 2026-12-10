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

func (l *smoothRateLimiter) reserveOneLocked(now time.Time) time.Time {
	l.resyncLocked(now)
	momentAvailable := l.nextFreeTicket
	storedToSpend := math.Min(1.0, l.storedPermits)
	freshPermits := 1.0 - storedToSpend
	l.storedPermits -= storedToSpend
	if freshPermits > 0 {
		waitNs := time.Duration(math.Ceil(freshPermits * l.stableIntervalNs))
		l.nextFreeTicket = l.nextFreeTicket.Add(waitNs)
	}
	return momentAvailable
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

// Acquire blocks until a permit is available or ctx is cancelled.
// Returns false if ctx is cancelled or its deadline expires before the permit matures.
func (l *smoothRateLimiter) Acquire(ctx context.Context) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}

	l.mu.Lock()
	now := l.nowFn()
	l.resyncLocked(now)
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok && l.nextFreeTicket.After(deadline) {
			// Avoid burning a future reservation when the caller's deadline cannot
			// possibly wait long enough to use it.
			l.mu.Unlock()
			return false
		}
	}
	momentAvailable := l.reserveOneLocked(now)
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
