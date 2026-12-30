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

func TestRateLimiter_DefaultRatesMatchJavaTron(t *testing.T) {
	rl := NewRateLimiter()
	base := time.Unix(100, 0)
	for code, burst := range map[byte]int{MsgSyncBlockChain: 4, MsgFetchInvData: 4, MsgDisconnect: 2, MsgPbftMsg: 501, MsgPbftCommitMsg: 1001} {
		for i := 0; i <= burst; i++ {
			if got := rl.allowAt(code, base); got != (i < burst) {
				t.Fatalf("code %x call %d allowed=%v, want %d immediate", code, i+1, got, burst)
			}
		}
	}
}

func TestRateLimiter_SmoothBurstyDebt(t *testing.T) {
	rl := NewRateLimiter()
	base := time.Unix(100, 0)
	for _, step := range []struct {
		micros  int
		permits int
	}{
		{0, 4}, {333332, 0}, {333333, 1}, {666665, 0}, {666666, 1},
		// At one second from the last burst, only two stored permits
		// and one advance are available. A longer idle restores all four.
		{1666666, 3}, {3000000, 4},
	} {
		now := base.Add(time.Duration(step.micros) * time.Microsecond)
		for i := 0; i <= step.permits; i++ {
			if got := rl.allowAt(MsgSyncBlockChain, now); got != (i < step.permits) {
				t.Fatalf("at %d us call %d allowed=%v", step.micros, i+1, got)
			}
		}
	}
	rl.register(0x42, 2.5)
	for _, step := range []struct {
		ms int
		ok bool
	}{{0, true}, {0, true}, {0, true}, {199, false}, {200, true}, {599, false}, {600, true}} {
		if rl.allowAt(0x42, base.Add(time.Duration(step.ms)*time.Millisecond)) != step.ok {
			t.Fatalf("fractional debt at %d ms", step.ms)
		}
	}
}

func TestRateLimiter_PbftMsgAndCommitLimits(t *testing.T) {
	base := time.Now()
	rl := NewRateLimiter()
	// MsgPbftMsg (0x34): 500/s burst accommodates multi-SR + maintenance-boundary
	// consensus bursts without dropping votes while throttling floods.
	for i := 0; i < 501; i++ {
		if !rl.allowAt(MsgPbftMsg, base) {
			t.Fatalf("MsgPbftMsg: attempt %d should be allowed within 500/s burst", i+1)
		}
	}
	if rl.allowAt(MsgPbftMsg, base) {
		t.Fatal("MsgPbftMsg: 502nd attempt in immediate burst should be throttled")
	}
	// Out-of-order earlier timestamp must not refill.
	if rl.allowAt(MsgPbftMsg, base.Add(-100*time.Millisecond)) {
		t.Fatal("MsgPbftMsg: backward timestamp must not refill tokens")
	}
	// Deterministic refill: 50ms @ 500/s = 25 tokens.
	t1 := base.Add(50 * time.Millisecond)
	for i := 0; i < 25; i++ {
		if !rl.allowAt(MsgPbftMsg, t1) {
			t.Fatalf("MsgPbftMsg: refilled token %d should be allowed after 50ms @ 500/s", i+1)
		}
	}
	if rl.allowAt(MsgPbftMsg, t1) {
		t.Fatal("MsgPbftMsg: 26th attempt after 50ms @ 500/s should be throttled")
	}

	// MsgPbftCommitMsg (0x14): rate 1000/s, burst 1000 prevents silently dropping
	// historical 0x14 SRL/BLOCK commit proofs during rapid sync bursts.
	for i := 0; i < 1001; i++ {
		if !rl.allowAt(MsgPbftCommitMsg, base) {
			t.Fatalf("MsgPbftCommitMsg: attempt %d should be allowed within 1000 burst", i+1)
		}
	}
	if rl.allowAt(MsgPbftCommitMsg, base) {
		t.Fatal("MsgPbftCommitMsg: 1002nd attempt in immediate burst should be throttled")
	}
	// Deterministic refill: 100ms @ 1000/s = 100 tokens.
	t2 := base.Add(100 * time.Millisecond)
	for i := 0; i < 100; i++ {
		if !rl.allowAt(MsgPbftCommitMsg, t2) {
			t.Fatalf("MsgPbftCommitMsg: refilled token %d should be allowed after 100ms @ 1000/s", i+1)
		}
	}
	if rl.allowAt(MsgPbftCommitMsg, t2) {
		t.Fatal("MsgPbftCommitMsg: 101st attempt after 100ms @ 1000/s should be throttled")
	}
	t3 := t2.Add(2 * time.Second)
	for i := 0; i < 1001; i++ {
		if !rl.allowAt(MsgPbftCommitMsg, t3) {
			t.Fatalf("MsgPbftCommitMsg: post-clamp token %d should be allowed", i+1)
		}
	}
	if rl.allowAt(MsgPbftCommitMsg, t3) {
		t.Fatal("MsgPbftCommitMsg: tokens must clamp at burst=1000")
	}

	// Sustained multi-second contract: 20 consecutive seconds of 3×101 = 303 msgs/s
	// must all pass without ever starving on later seconds.
	rlSustained := NewRateLimiter()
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
