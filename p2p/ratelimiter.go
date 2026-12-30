package p2p

import (
	"sync"
	"time"
)

// RateLimiter mirrors java-tron's P2pRateLimiter (Guava SmoothBursty).
// Sync and sync-fetch allow 3/s each, disconnect allows 1/s. The local
// PBFT ceilings are 500/s for votes and 1000/s for commit proofs.
// Unregistered types are unrestricted.
type RateLimiter struct {
	mu      sync.Mutex
	buckets map[byte]*tokenBucket
}

type tokenBucket struct {
	stored   float64
	rate     float64
	nextFree time.Time
}

// NewRateLimiter returns a rate limiter with java-tron's default rates and
// per-peer PBFT DoS ceilings wired in.
func NewRateLimiter() *RateLimiter {
	rl := &RateLimiter{buckets: make(map[byte]*tokenBucket)}
	rl.register(MsgSyncBlockChain, 3.0)
	rl.register(MsgFetchInvData, 3.0)
	rl.register(MsgDisconnect, 1.0)
	rl.register(MsgPbftMsg, 500)
	rl.register(MsgPbftCommitMsg, 1000)
	return rl
}

func (rl *RateLimiter) register(msgType byte, rate float64) {
	// Java sets the rate from infinity, starting with one full second stored.
	rl.buckets[msgType] = &tokenBucket{rate: rate, stored: rate}
}

// Allow returns true if a permit is available for msgType, false if throttled.
func (rl *RateLimiter) Allow(msgType byte) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	return rl.allowAt(msgType, time.Now())
}

// allowAt requires serialized access. Read the clock under the lock in
// Allow so concurrent calls cannot arrive out of time order.
func (rl *RateLimiter) allowAt(msgType byte, now time.Time) bool {
	b, ok := rl.buckets[msgType]
	if !ok {
		return true
	}
	if now.Before(b.nextFree) {
		return false
	}
	// Guava's clock and ticket costs are in whole microseconds. Only time
	// after the previous ticket is paid off can refill stored permits.
	interval := 1e6 / b.rate
	elapsed := now.Sub(b.nextFree).Microseconds()
	b.stored = min(b.rate, b.stored+float64(elapsed)/interval)
	spend := min(1, b.stored)
	b.stored -= spend
	// The fresh fraction is charged to the next caller, so an idle limiter
	// admits floor(rate)+1 immediate single-permit requests.
	b.nextFree = now.Add(time.Duration((1-spend)*interval) * time.Microsecond)
	return true
}
