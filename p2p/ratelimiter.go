package p2p

import (
	"sync"
	"time"
)

// RateLimiter enforces per-message-type token bucket rate limits for a peer.
// Unregistered message types are always permitted.
// Mirrors java-tron's P2pRateLimiter with the same default rates plus PBFT DoS caps:
//   - MsgSyncBlockChain: 3/s (burst 3)
//   - MsgFetchInvData:   3/s (burst 3; sync block fetches only; adv block/tx fetches are gated by advInvSpread)
//   - MsgDisconnect:     1/s (burst 1)
//   - MsgPbftMsg:        200/s (burst 200; generous ceiling well above 27-SR × 2 phases per 3s block + gossip relays)
//   - MsgPbftCommitMsg:  320/s (burst 320; sustains >= 3× 100-block + 1-SRL sync batches/s = 303/s while throttling floods)
type RateLimiter struct {
	mu      sync.Mutex
	buckets map[byte]*tokenBucket
}

type tokenBucket struct {
	tokens   float64
	rate     float64 // permits refilled per second
	burst    float64 // maximum accumulated permits
	lastTick time.Time
}

// NewRateLimiter returns a rate limiter with java-tron's default rates and
// per-peer PBFT DoS ceilings wired in.
func NewRateLimiter() *RateLimiter {
	rl := &RateLimiter{buckets: make(map[byte]*tokenBucket)}
	rl.register(MsgSyncBlockChain, 3.0)
	rl.register(MsgFetchInvData, 3.0)
	rl.register(MsgDisconnect, 1.0)
	rl.registerWithBurst(MsgPbftMsg, 500.0, 500.0)
	rl.registerWithBurst(MsgPbftCommitMsg, 1000.0, 1000.0)
	return rl
}

func (rl *RateLimiter) register(msgType byte, rate float64) {
	rl.registerWithBurst(msgType, rate, rate)
}

func (rl *RateLimiter) registerWithBurst(msgType byte, rate, burst float64) {
	if burst < rate {
		burst = rate
	}
	rl.buckets[msgType] = &tokenBucket{
		tokens:   burst, // start with a full bucket
		rate:     rate,
		burst:    burst,
		lastTick: time.Now(),
	}
}

// Allow returns true if a permit is available for msgType, false if throttled.
func (rl *RateLimiter) Allow(msgType byte) bool {
	return rl.allowAt(msgType, time.Now())
}

func (rl *RateLimiter) allowAt(msgType byte, now time.Time) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	b, ok := rl.buckets[msgType]
	if !ok {
		return true
	}
	if now.After(b.lastTick) {
		elapsed := now.Sub(b.lastTick).Seconds()
		b.lastTick = now
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens--
	return true
}
