package forks

import (
	"sync"
	"testing"
)

// statsWithUpvotes returns a witness bitmap of `total` slots with the first
// `up` voting VoteUpgrade and the remainder VoteDowngrade.
func statsWithUpvotes(total, up int) []byte {
	s := make([]byte, total)
	for i := 0; i < up && i < total; i++ {
		s[i] = VoteUpgrade
	}
	return s
}

// blockTimeBeforeFork returns a timestamp one millisecond before version's
// ceil-aligned hard-fork time, so the time gate blocks regardless of votes.
func blockTimeBeforeFork(version int32) int64 {
	vp, _ := lookupVersion(version)
	aligned := ((vp.HardForkTime-1)/maintenanceInterval + 1) * maintenanceInterval
	return aligned - 1
}

// TestVersionPassCache_NilDelegatesToUncached locks the nil-receiver contract:
// a nil cache must be safe and answer exactly like the plain uncached call, so
// the single-block producer path can pass nil with zero behaviour change.
func TestVersionPassCache_NilDelegatesToUncached(t *testing.T) {
	var c *VersionPassCache // nil
	store := newCountingForkStore()

	store.data[35] = statsWithUpvotes(27, 10) // below quorum → false
	if got, want := c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval),
		PassVersionFromStore(store, 35, blockTimeAfterFork(35), maintenanceInterval); got != want {
		t.Fatalf("nil cache (pending): got %v want %v", got, want)
	}
	store.data[35] = statsWithUpvotes(27, 19) // at quorum → true
	if got, want := c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval),
		PassVersionFromStore(store, 35, blockTimeAfterFork(35), maintenanceInterval); got != want {
		t.Fatalf("nil cache (passed): got %v want %v", got, want)
	}
}

// runVersionPassBoundaryScenario drives version 35 from pending to passed —
// time-gated, then rate-gated, then crossing the quorum, then a later block —
// answering each step through the supplied cache (nil = uncached).
func runVersionPassBoundaryScenario(cache *VersionPassCache) []bool {
	store := newCountingForkStore()
	var out []bool
	// 1) full votes but before the aligned hard-fork time → false (time gate).
	store.data[35] = statsWithUpvotes(27, 27)
	out = append(out, cache.Pass(store, 35, blockTimeBeforeFork(35), maintenanceInterval))
	// 2) past the time gate, just below the 70% quorum → false (rate gate).
	store.data[35] = statsWithUpvotes(27, 18)
	out = append(out, cache.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval))
	// 3) past the time gate, at quorum (ceil(0.70*27)=19) → true (records it).
	store.data[35] = statsWithUpvotes(27, 19)
	out = append(out, cache.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval))
	// 4) a strictly later block with even more votes → still true.
	store.data[35] = statsWithUpvotes(27, 25)
	out = append(out, cache.Pass(store, 35, blockTimeAfterFork(35)+maintenanceInterval, maintenanceInterval))
	return out
}

// TestVersionPassCache_EquivalentToUncachedAcrossForkBoundary is the core
// byte-identity property: a warm cache must answer exactly like the uncached
// store tally at every step of a fork-activation crossing.
func TestVersionPassCache_EquivalentToUncachedAcrossForkBoundary(t *testing.T) {
	uncached := runVersionPassBoundaryScenario(nil)
	cached := runVersionPassBoundaryScenario(NewVersionPassCache())

	want := []bool{false, false, true, true}
	for i := range want {
		if uncached[i] != want[i] {
			t.Errorf("step %d uncached = %v, want %v", i, uncached[i], want[i])
		}
		if cached[i] != uncached[i] {
			t.Errorf("step %d cached = %v diverges from uncached %v", i, cached[i], uncached[i])
		}
	}
}

// TestVersionPassCache_ShortCircuitsStoreAfterPass gives the optimization
// teeth: once a version passes, a later call must answer true WITHOUT touching
// the store again — even if the underlying bitmap is later corrupted below
// quorum (which on a real chain only a reorg can do, and that calls Reset).
func TestVersionPassCache_ShortCircuitsStoreAfterPass(t *testing.T) {
	c := NewVersionPassCache()
	store := newCountingForkStore()

	store.data[35] = statsWithUpvotes(27, 19)
	if !c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("v35 at quorum should pass")
	}

	// Sanity: an uncached read of the now-corrupted bitmap is false.
	store.data[35] = statsWithUpvotes(27, 0)
	if PassVersionFromStore(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("uncached sanity: corrupted bitmap must read false")
	}

	readsBefore := store.reads
	if !c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("cache must short-circuit a passed version to true")
	}
	if store.reads != readsBefore {
		t.Errorf("cache must not read the store after pass: reads %d → %d", readsBefore, store.reads)
	}
}

// TestVersionPassCache_ResetRevertsToLiveRead proves Reset is load-bearing for
// reorg safety: a version cached as passed on one branch must be re-evaluated
// from live state after a rewind, which only happens if Reset cleared it.
func TestVersionPassCache_ResetRevertsToLiveRead(t *testing.T) {
	c := NewVersionPassCache()
	store := newCountingForkStore()

	store.data[35] = statsWithUpvotes(27, 19)
	if !c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("v35 should pass and be cached")
	}

	// A reorg rewinds to a branch where v35 never reached quorum.
	c.Reset()
	store.data[35] = statsWithUpvotes(27, 3)
	if c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("after Reset the cache must re-read live state (false on the rewound branch)")
	}
}

// TestVersionPassCache_PendingResultNotCached proves the root cache retains its
// legacy true-only semantics. BlockScope is the only object allowed to retain
// false, preventing accidental cross-block latching at non-block call sites.
func TestVersionPassCache_PendingResultNotCached(t *testing.T) {
	c := NewVersionPassCache()
	store := newCountingForkStore()

	store.data[35] = statsWithUpvotes(27, 3) // below quorum → false
	if c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("below quorum must be pending/false")
	}
	// Re-checking while STILL below quorum must stay false: memoizing a pending
	// result would wrongly latch the gate open before quorum is actually met.
	if c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("a still-pending version must never be memoized as passed")
	}

	// Votes climb to quorum on a later block; the earlier false must not stick.
	store.data[35] = statsWithUpvotes(27, 19)
	if !c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("once quorum is reached Pass must return true (a pending false is never cached)")
	}
}

// TestVersionPassCache_BlockScopeCachesPendingResult gives the live-sync
// optimization teeth. Fork votes cannot change while one block's transaction
// loop is running, so a pending result is read once and reused for every later
// gate in that block. A new block scope must re-read it and observe quorum.
func TestVersionPassCache_BlockScopeCachesPendingResult(t *testing.T) {
	root := NewVersionPassCache()
	store := newCountingForkStore()
	store.data[35] = statsWithUpvotes(27, 3)

	block := root.BlockScope()
	if block.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("below quorum must be pending/false")
	}
	readsAfterFirst := store.reads
	for range 100 {
		if block.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
			t.Fatal("same-block pending result changed")
		}
	}
	if store.reads != readsAfterFirst {
		t.Fatalf("same block re-read pending version: reads %d -> %d", readsAfterFirst, store.reads)
	}

	// This mutation models the fork-controller update between blocks. The old
	// scope intentionally remains immutable; the next scope sees the update.
	store.data[35] = statsWithUpvotes(27, 19)
	if block.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("an existing block scope must retain its pending answer")
	}
	nextBlock := root.BlockScope()
	if !nextBlock.Pass(store, 35, blockTimeAfterFork(35)+1, maintenanceInterval) {
		t.Fatal("fresh block scope must observe newly reached quorum")
	}
	if store.reads != readsAfterFirst+1 {
		t.Fatalf("fresh block scope reads = %d, want %d", store.reads, readsAfterFirst+1)
	}
	if !root.IsPassed(35) {
		t.Fatal("newly passed version must be promoted to the cross-block cache")
	}
}

// TestVersionPassCache_BlockScopesSharePassedResults proves the per-block view
// does not weaken the original monotonic-TRUE optimization: once any scope sees
// quorum, all future scopes return true without touching the store.
func TestVersionPassCache_BlockScopesSharePassedResults(t *testing.T) {
	root := NewVersionPassCache()
	store := newCountingForkStore()
	store.data[35] = statsWithUpvotes(27, 19)

	if !root.BlockScope().Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("v35 at quorum should pass")
	}
	readsAfterPass := store.reads
	store.data[35] = statsWithUpvotes(27, 0)
	if !root.BlockScope().Pass(store, 35, blockTimeAfterFork(35)+1, maintenanceInterval) {
		t.Fatal("later scope must use monotonic passed result")
	}
	if store.reads != readsAfterPass {
		t.Fatalf("passed version re-read across scopes: reads %d -> %d", readsAfterPass, store.reads)
	}
}

// TestVersionPassCache_PerVersionIndependent proves the cache keys on version:
// memoizing v27 must not leak a true answer to a still-pending v35.
func TestVersionPassCache_PerVersionIndependent(t *testing.T) {
	c := NewVersionPassCache()
	store := newCountingForkStore()

	store.data[27] = statsWithUpvotes(27, 27) // well past the 80% quorum
	store.data[35] = statsWithUpvotes(27, 2)  // nowhere near the 70% quorum
	if !c.Pass(store, 27, blockTimeAfterFork(27), maintenanceInterval) {
		t.Fatal("v27 should pass")
	}
	if c.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
		t.Fatal("v35 must stay pending even though v27 is cached (per-version keying)")
	}
	if !c.IsPassed(27) {
		t.Fatal("IsPassed(27) should report the memoized version")
	}
	if c.IsPassed(35) {
		t.Fatal("IsPassed(35) must be false for a pending version")
	}
}

func BenchmarkVersionPassCachePending(b *testing.B) {
	b.Run("root_true_only", func(b *testing.B) {
		cache := NewVersionPassCache()
		store := newCountingForkStore()
		store.data[35] = statsWithUpvotes(27, 3)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if cache.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
				b.Fatal("pending version passed")
			}
		}
	})

	b.Run("block_scope", func(b *testing.B) {
		cache := NewVersionPassCache().BlockScope()
		store := newCountingForkStore()
		store.data[35] = statsWithUpvotes(27, 3)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if cache.Pass(store, 35, blockTimeAfterFork(35), maintenanceInterval) {
				b.Fatal("pending version passed")
			}
		}
	})
}

type concurrentForkStore map[int32][]byte

func (s concurrentForkStore) ReadForkStats(version int32) []byte { return s[version] }

// TestVersionPassCacheOutOfRangeAndConcurrentRace verifies EXEC-20:
// (a) out-of-range versions (-1, 64, 999) use the lazy map fallback cleanly,
// (b) concurrent Pass/IsPassed/Reset across goroutines is race-free under -race.
func TestVersionPassCacheOutOfRangeAndConcurrentRace(t *testing.T) {
	root := NewVersionPassCache()
	store := newCountingForkStore()

	// Out-of-range versions (-1, 64, 999) fall back to lazy maps without panicking.
	scope := root.BlockScope()
	for _, v := range []int32{-1, 64, 999} {
		if scope.Pass(store, v, blockTimeAfterFork(35), maintenanceInterval) {
			t.Fatalf("unknown out-of-range version %d should return false", v)
		}
		if scope.IsPassed(v) {
			t.Fatalf("out-of-range version %d should not be marked passed", v)
		}
		// Second call hits pending fallback map.
		if scope.Pass(store, v, blockTimeAfterFork(35), maintenanceInterval) {
			t.Fatalf("pending out-of-range version %d should stay false", v)
		}
		// Inject directly into root epoch to exercise out-of-range passed hit + IsPassed + Reset.
		root.loadEpoch().set(v)

		if !root.IsPassed(v) || !scope.IsPassed(v) {
			t.Fatalf("out-of-range version %d should report IsPassed=true", v)
		}
		if !scope.Pass(store, v, blockTimeAfterFork(35), maintenanceInterval) {
			t.Fatalf("out-of-range version %d cached as passed should return true", v)
		}
	}
	scope.Reset()
	for _, v := range []int32{-1, 64, 999} {
		if root.IsPassed(v) {
			t.Fatalf("Reset must clear out-of-range version %d", v)
		}
	}

	// Concurrent Pass / IsPassed / Reset stress under -race (in-range + out-of-range).
	raceStore := concurrentForkStore{
		35: statsWithUpvotes(27, 19),
		27: statsWithUpvotes(27, 27),
	}
	ts := blockTimeAfterFork(35)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				sc := root.BlockScope()
				_ = sc.Pass(raceStore, 35, ts, maintenanceInterval)
				_ = sc.Pass(raceStore, 27, ts, maintenanceInterval)
				_ = sc.Pass(raceStore, 64, ts, maintenanceInterval)
				_ = sc.Pass(raceStore, -1, ts, maintenanceInterval)
				_ = root.IsPassed(35)
				_ = root.IsPassed(999)
				if i%50 == 0 && id == 0 {
					root.Reset()
				}
			}
		}(g)
	}
	wg.Wait()
}

type barrierForkStore struct {
	mu      sync.Mutex
	stats   map[int32][]byte
	entered chan struct{}
	release chan struct{}
	blockOn int32
	armed   bool
}

func (s *barrierForkStore) ReadForkStats(version int32) []byte {
	s.mu.Lock()
	shouldBlock := s.armed && version == s.blockOn
	if shouldBlock {
		s.armed = false
	}
	raw := append([]byte(nil), s.stats[version]...)
	s.mu.Unlock()
	if shouldBlock {
		close(s.entered)
		<-s.release
	}
	return raw
}

// TestVersionPassCache_PassResetNoABAPollution deterministically reproduces
// the check-then-publish ABA race between Pass and Reset under -race:
//  1. A goroutine evaluates Pass(v35) before Reset and blocks inside the store
//     after reading a passing (19/27) bitmap.
//  2. The main goroutine rewinds the store to below-quorum (3/27) and calls Reset().
//  3. The blocked Pass goroutine resumes and attempts to publish its stale true.
//  4. Because Reset swapped the epoch atomically, the stale write lands only in
//     the abandoned epoch: IsPassed(35) stays false and a subsequent Pass reads
//     the live rewound store and returns false.
//
// Also covers the symmetric BlockScope pending-false vs Reset race and zero-value
// VersionPassCache{} safety.
func TestVersionPassCache_PassResetNoABAPollution(t *testing.T) {
	ts := blockTimeAfterFork(35)

	t.Run("root_true_vs_reset", func(t *testing.T) {
		root := NewVersionPassCache()
		store := &barrierForkStore{
			stats:   map[int32][]byte{35: statsWithUpvotes(27, 19)},
			entered: make(chan struct{}),
			release: make(chan struct{}),
			blockOn: 35,
			armed:   true,
		}

		done := make(chan bool, 1)
		go func() {
			done <- root.Pass(store, 35, ts, maintenanceInterval)
		}()

		<-store.entered
		// Simulate reorg: flip underlying store below quorum and Reset the cache.
		store.mu.Lock()
		store.stats[35] = statsWithUpvotes(27, 3)
		store.mu.Unlock()
		root.Reset()

		// Release the pre-reset Pass goroutine so it finishes and writes to its epoch.
		close(store.release)
		if preResetResult := <-done; !preResetResult {
			t.Fatal("pre-reset Pass should return true for the pre-reorg bitmap it read")
		}

		// The post-reset epoch must NOT be polluted by the pre-reset Pass!
		if root.IsPassed(35) {
			t.Fatal("ABA pollution: pre-reset Pass polluted post-reset IsPassed(35)")
		}
		if root.Pass(store, 35, ts, maintenanceInterval) {
			t.Fatal("ABA pollution: post-reset Pass must read live rewound store and return false")
		}
	})

	t.Run("block_scope_pending_false_vs_reset", func(t *testing.T) {
		root := NewVersionPassCache()
		scope := root.BlockScope()
		store := &barrierForkStore{
			stats:   map[int32][]byte{35: statsWithUpvotes(27, 3)},
			entered: make(chan struct{}),
			release: make(chan struct{}),
			blockOn: 35,
			armed:   true,
		}

		done := make(chan bool, 1)
		go func() {
			done <- scope.Pass(store, 35, ts, maintenanceInterval)
		}()

		<-store.entered
		store.mu.Lock()
		store.stats[35] = statsWithUpvotes(27, 19)
		store.mu.Unlock()
		scope.Reset()

		close(store.release)
		if preResetResult := <-done; preResetResult {
			t.Fatal("pre-reset BlockScope Pass should return false for the pre-reset bitmap it read")
		}
		if !scope.Pass(store, 35, ts, maintenanceInterval) {
			t.Fatal("ABA pollution: pre-reset pending false polluted post-reset BlockScope")
		}
		if !root.IsPassed(35) {
			t.Fatal("post-reset passing result must be promoted to root epoch")
		}
	})

	t.Run("zero_value_cache_safe", func(t *testing.T) {
		var zero VersionPassCache
		store := concurrentForkStore{35: statsWithUpvotes(27, 19)}
		if !zero.Pass(store, 35, ts, maintenanceInterval) {
			t.Fatal("zero-value VersionPassCache Pass should succeed")
		}
		if !zero.IsPassed(35) {
			t.Fatal("zero-value VersionPassCache IsPassed should report true")
		}
		zero.Reset()
		if zero.IsPassed(35) {
			t.Fatal("zero-value VersionPassCache Reset should clear passed state")
		}
	})

	t.Run("pre_reset_block_scope_first_pass_after_root_reset_no_pollution", func(t *testing.T) {
		root := NewVersionPassCache()
		oldStore := concurrentForkStore{35: statsWithUpvotes(27, 19)}
		newStore := concurrentForkStore{35: statsWithUpvotes(27, 3)}

		// Create a block scope BEFORE root.Reset() (bound to the pre-rewind epoch),
		// then perform root.Reset(), and only THEN call scope.Pass for the first time
		// with the old pre-rewind snapshot.
		staleScope := root.BlockScope()
		root.Reset()

		if !staleScope.Pass(oldStore, 35, ts, maintenanceInterval) {
			t.Fatal("pre-rewind scope reading oldStore should return true for its own call")
		}
		if root.IsPassed(35) {
			t.Fatal("epoch pollution: pre-reset BlockScope polluted post-reset root IsPassed(35)")
		}
		if root.Pass(newStore, 35, ts, maintenanceInterval) {
			t.Fatal("epoch pollution: post-reset root.Pass must read live newStore and return false")
		}
		if root.BlockScope().Pass(newStore, 35, ts, maintenanceInterval) {
			t.Fatal("epoch pollution: fresh post-reset BlockScope must return false on newStore")
		}
	})

	t.Run("concurrent_scope_resets_keep_passed_and_pending_atomic_and_aligned_with_root", func(t *testing.T) {
		root := NewVersionPassCache()
		scope := root.BlockScope()
		passingStore := concurrentForkStore{
			27: statsWithUpvotes(27, 27), // meets v27's 80% quorum to exercise concurrent passed promotion
			35: statsWithUpvotes(27, 19),
		}
		pendingStore := concurrentForkStore{35: statsWithUpvotes(27, 3)}

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					if id%2 == 0 {
						scope.Reset()
					} else {
						_ = scope.Pass(pendingStore, 35, ts, maintenanceInterval)
						_ = scope.Pass(passingStore, 27, ts, maintenanceInterval)
					}
				}
			}(g)
		}
		wg.Wait()

		// Serialized Reset guarantees scope.state.passed never diverges from root.epoch.
		if scope.state.Load().passed != root.epoch.Load() {
			t.Fatal("concurrent scope.Reset() diverged scope.state.passed from root.epoch")
		}
		// Final clean reset + pass through scope must promote into root.epoch.
		scope.Reset()
		if !scope.Pass(passingStore, 35, ts, maintenanceInterval) {
			t.Fatal("post-reset scope.Pass should observe passingStore")
		}
		if !root.IsPassed(35) {
			t.Fatal("post-reset scope.Pass(true) must promote to root.IsPassed(35)")
		}
	})
}

func BenchmarkVersionPassCacheBlockScopeAndPassEXEC20(b *testing.B) {
	root := NewVersionPassCache()
	store := newCountingForkStore()
	store.data[35] = statsWithUpvotes(27, 19)
	ts := blockTimeAfterFork(35)
	if !root.Pass(store, 35, ts, maintenanceInterval) {
		b.Fatal("v35 should pass")
	}

	b.Run("BlockScope_plus_Pass_hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sc := root.BlockScope()
			if !sc.Pass(store, 35, ts, maintenanceInterval) {
				b.Fatal("expected hit")
			}
		}
	})

	b.Run("Pass_hot_hit", func(b *testing.B) {
		sc := root.BlockScope()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if !sc.Pass(store, 35, ts, maintenanceInterval) {
				b.Fatal("expected hit")
			}
		}
	})
}
