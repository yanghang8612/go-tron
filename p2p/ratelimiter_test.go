package p2p

import (
	"sync"
	"testing"
	"time"
)

func TestRateLimiter_UnregisteredAlwaysAllowed(t *testing.T) {
	rl := &RateLimiter{buckets: make(map[byte]*tokenBucket)}
	for i := 0; i < 100; i++ {
		if !rl.Allow(0x42) {
			t.Fatal("unregistered type should always be allowed")
		}
	}
}

func TestRateLimiter_AllowsUpToRate(t *testing.T) {
	rl := &RateLimiter{buckets: make(map[byte]*tokenBucket)}
	rl.register(0x01, 3.0) // 3 permits/s

	// First 3 permits should succeed (bucket starts full at rate=3)
	allowed := 0
	for i := 0; i < 3; i++ {
		if rl.Allow(0x01) {
			allowed++
		}
	}
	if allowed != 3 {
		t.Fatalf("expected 3 allows, got %d", allowed)
	}
	// 4th should be throttled
	if rl.Allow(0x01) {
		t.Fatal("4th allow should be throttled")
	}
}

func TestRateLimiter_RefillsOverTime(t *testing.T) {
	rl := &RateLimiter{buckets: make(map[byte]*tokenBucket)}
	rl.register(0x01, 3.0)

	// Drain the bucket
	for i := 0; i < 3; i++ {
		rl.Allow(0x01)
	}
	if rl.Allow(0x01) {
		t.Fatal("should be throttled after draining")
	}

	// Wait for ~1 token to refill (1s × 3/s = 3 tokens, but we only need 1)
	time.Sleep(400 * time.Millisecond)
	if !rl.Allow(0x01) {
		t.Fatal("should have refilled at least 1 token after 400ms @ 3/s")
	}
}

func TestRateLimiter_DefaultRatesMatchJavaTron(t *testing.T) {
	rl := NewRateLimiter()

	// MsgSyncBlockChain: 3/s — first 3 pass, 4th fails
	for i := 0; i < 3; i++ {
		if !rl.Allow(MsgSyncBlockChain) {
			t.Fatalf("SyncBlockChain: attempt %d should be allowed", i+1)
		}
	}
	if rl.Allow(MsgSyncBlockChain) {
		t.Fatal("SyncBlockChain: 4th attempt should be throttled")
	}

	// MsgFetchInvData: 3/s
	rl2 := NewRateLimiter()
	for i := 0; i < 3; i++ {
		if !rl2.Allow(MsgFetchInvData) {
			t.Fatalf("FetchInvData: attempt %d should be allowed", i+1)
		}
	}
	if rl2.Allow(MsgFetchInvData) {
		t.Fatal("FetchInvData: 4th attempt should be throttled")
	}

	// MsgDisconnect: 1/s — first 1 passes, 2nd fails
	rl3 := NewRateLimiter()
	if !rl3.Allow(MsgDisconnect) {
		t.Fatal("Disconnect: first attempt should be allowed")
	}
	if rl3.Allow(MsgDisconnect) {
		t.Fatal("Disconnect: 2nd attempt should be throttled")
	}
}

func TestRateLimiter_PbftMsgAndCommitLimits(t *testing.T) {
	base := time.Now()
	rl := NewRateLimiter()
	rl.mu.Lock()
	rl.buckets[MsgPbftMsg].lastTick = base
	rl.buckets[MsgPbftCommitMsg].lastTick = base
	rl.mu.Unlock()

	// MsgPbftMsg (0x34): 200/s burst accommodates a full 27-SR × 2-phase consensus burst
	// with ample headroom for relays, then throttles floods.
	for i := 0; i < 200; i++ {
		if !rl.allowAt(MsgPbftMsg, base) {
			t.Fatalf("MsgPbftMsg: attempt %d should be allowed within 200/s burst", i+1)
		}
	}
	if rl.allowAt(MsgPbftMsg, base) {
		t.Fatal("MsgPbftMsg: 201st attempt in immediate burst should be throttled")
	}
	// Out-of-order earlier timestamp must not refill.
	if rl.allowAt(MsgPbftMsg, base.Add(-100*time.Millisecond)) {
		t.Fatal("MsgPbftMsg: backward timestamp must not refill tokens")
	}
	// Deterministic refill: 50ms @ 200/s = 10 tokens.
	t1 := base.Add(50 * time.Millisecond)
	for i := 0; i < 10; i++ {
		if !rl.allowAt(MsgPbftMsg, t1) {
			t.Fatalf("MsgPbftMsg: refilled token %d should be allowed after 50ms @ 200/s", i+1)
		}
	}
	if rl.allowAt(MsgPbftMsg, t1) {
		t.Fatal("MsgPbftMsg: 11th attempt after 50ms @ 200/s should be throttled")
	}

	// MsgPbftCommitMsg (0x14): rate 320/s, burst 320 sustains 3× (100-block + 1-SRL)
	// = 303 msgs/s across consecutive seconds without drops, while throttling floods.
	for i := 0; i < 320; i++ {
		if !rl.allowAt(MsgPbftCommitMsg, base) {
			t.Fatalf("MsgPbftCommitMsg: attempt %d should be allowed within 320 burst", i+1)
		}
	}
	if rl.allowAt(MsgPbftCommitMsg, base) {
		t.Fatal("MsgPbftCommitMsg: 321st attempt in immediate burst should be throttled")
	}
	// Deterministic refill: 100ms @ 320/s = 32 tokens; 2s clamps at burst=320.
	t2 := base.Add(100 * time.Millisecond)
	for i := 0; i < 32; i++ {
		if !rl.allowAt(MsgPbftCommitMsg, t2) {
			t.Fatalf("MsgPbftCommitMsg: refilled token %d should be allowed after 100ms @ 320/s", i+1)
		}
	}
	if rl.allowAt(MsgPbftCommitMsg, t2) {
		t.Fatal("MsgPbftCommitMsg: 33rd attempt after 100ms @ 320/s should be throttled")
	}
	t3 := t2.Add(2 * time.Second)
	for i := 0; i < 320; i++ {
		if !rl.allowAt(MsgPbftCommitMsg, t3) {
			t.Fatalf("MsgPbftCommitMsg: post-clamp token %d should be allowed", i+1)
		}
	}
	if rl.allowAt(MsgPbftCommitMsg, t3) {
		t.Fatal("MsgPbftCommitMsg: tokens must clamp at burst=320")
	}

	// Sustained multi-second contract: 20 consecutive seconds of 3×101 = 303 msgs/s
	// must all pass without ever starving on later seconds.
	rlSustained := NewRateLimiter()
	rlSustained.mu.Lock()
	rlSustained.buckets[MsgPbftCommitMsg].lastTick = base
	rlSustained.mu.Unlock()
	for sec := 0; sec < 20; sec++ {
		now := base.Add(time.Duration(sec) * time.Second)
		for i := 0; i < 303; i++ {
			if !rlSustained.allowAt(MsgPbftCommitMsg, now) {
				t.Fatalf("sustained sync commit dropped at second %d msg %d", sec, i+1)
			}
		}
	}

	// Concurrent Allow stress under -race.
	rlConc := NewRateLimiter()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 64 {
				rlConc.Allow(MsgPbftMsg)
				rlConc.Allow(MsgPbftCommitMsg)
			}
		}()
	}
	wg.Wait()
}
