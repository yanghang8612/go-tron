package forks

import (
	"sync"
	"sync/atomic"
)

// VersionPassCache memoizes the set of SR software-fork versions already
// observed to PASS (ceil-aligned HardForkTime gate + vote-rate quorum met) on
// the canonical chain, so the per-transaction fork gate during block execution
// can skip the fork-stats store read + vote tally for a version that has
// already activated. On a synced / near-head node every relevant version
// (energy-bill, multi-sig-v2, cpu-time-guard, …) passed millions of blocks ago,
// yet the uncached gate re-reads and re-tallies its bitmap once per
// transaction — measured at ~3.6% of total sync CPU on a Nile node
// (2026-06-14). This mirrors the proposalScanCache terminal-skip pattern
// (core/proposal_scan_cache.go).
//
// Correctness rests on one invariant, identical to java-tron's
// ForkController.latestVersion freeze: on a linear chain a version's "passed"
// state is monotonic. PassVersionFromStore answers true only once both the
// ceil-aligned HardForkTime gate (monotonic in the strictly-increasing latest
// block time) and the vote-rate quorum hold; java-tron then calls
// saveLatestVersion + upgrade(), freezing the bitmap all-upgrade so the gate
// never re-opens, and go-tron's ForkController.Reset preserves passed versions
// across maintenance boundaries. So once Pass(V) is true it stays true for
// every later block — EXCEPT across a reorg that rewinds below V's activation
// block, which is exactly why switchFork (and a failed apply) call Reset.
//
// Passed TRUE results are memoized across blocks. A block-scoped view created
// by BlockScope additionally memoizes FALSE results for that one block: fork
// votes and the previous-head timestamp are immutable while processBlock runs,
// so every transaction in the block must receive the same answer. The next
// block gets a fresh view and therefore re-reads pending versions, allowing a
// quorum transition to become visible at the exact same boundary as the
// uncached implementation.
//
// Real TRON protocol versions (versions.go) lie in [0, 64), so passed/pending
// hits run lock-free via atomic 64-bit bitmasks with zero map allocation in
// BlockScope(). Out-of-range synthetic test versions (v < 0 || v >= 64) fall
// back lazily to mutex-guarded maps.
// versionPassEpoch holds a single generation of memoized version bits (and
// lazy overflow map for synthetic out-of-range versions). Swapping to a new
// epoch on Reset guarantees that an in-flight Pass that read pre-reset state
// publishes only into the abandoned epoch and can never pollute the new one.
type versionPassEpoch struct {
	mask atomic.Uint64

	mu  sync.Mutex
	ext map[int32]struct{}
}

func (e *versionPassEpoch) has(version int32) bool {
	if uint32(version) < 64 {
		return e.mask.Load()&(uint64(1)<<uint(version)) != 0
	}
	e.mu.Lock()
	_, ok := e.ext[version]
	e.mu.Unlock()
	return ok
}

func (e *versionPassEpoch) set(version int32) {
	if uint32(version) < 64 {
		e.mask.Or(uint64(1) << uint(version))
		return
	}
	e.mu.Lock()
	if e.ext == nil {
		e.ext = make(map[int32]struct{})
	}
	e.ext[version] = struct{}{}
	e.mu.Unlock()
}

// versionPassScopeState pairs a BlockScope's root-passed epoch and its local
// pending-false epoch in a single immutable generation object. Publishing both
// pointers together via one atomic.Pointer ensures Pass() captures a consistent
// (passed, pending) pair in a single atomic load and can never mix a pre-reset
// passed epoch with a post-reset pending epoch.
type versionPassScopeState struct {
	passed  *versionPassEpoch
	pending *versionPassEpoch
}

type VersionPassCache struct {
	// resetMu (used only on the root cache) serializes competing Reset() calls
	// so root.epoch and a child scope's state.passed can never diverge. Pass()
	// and IsPassed() never acquire resetMu.
	resetMu sync.Mutex

	// epoch holds the cross-block monotonic TRUE set on the root cache.
	epoch atomic.Pointer[versionPassEpoch]
	// state holds the atomic (passed, pending) generation pair on a BlockScope.
	state atomic.Pointer[versionPassScopeState]

	// inlineEpoch and inlineState provide initial backing storage without extra
	// heap allocations in NewVersionPassCache() / BlockScope(); Reset() swaps
	// in fresh heap structs so abandoned generations stay valid for in-flight
	// Pass() calls.
	inlineEpoch versionPassEpoch
	inlineState versionPassScopeState

	// parent is non-nil only for a block-scoped view. Cross-block TRUE results
	// live in the root cache; pending contains FALSE results observed by this
	// block only and is discarded with the view after processBlock returns.
	parent *VersionPassCache
}

// NewVersionPassCache returns an empty cache ready for the block-execution path.
func NewVersionPassCache() *VersionPassCache {
	c := &VersionPassCache{}
	c.epoch.Store(&c.inlineEpoch)
	return c
}

// BlockScope returns an isolated per-block view of c. The view shares c's
// monotonic passed-version set but owns a fresh pending-version set, allowing
// repeated FALSE gates within one block to avoid the rooted fork-stats read.
// Callers must not reuse the returned view for another block. Nil is preserved
// so optional-cache call sites retain their existing behaviour.
func (c *VersionPassCache) BlockScope() *VersionPassCache {
	if c == nil {
		return nil
	}
	root := c.root()
	scope := &VersionPassCache{
		parent: root,
	}
	// Bind the block scope atomically to the root epoch active at creation time
	// paired with its fresh pending epoch so a pre-rewind scope holding an old
	// store snapshot can never pollute a post-Reset root epoch.
	scope.inlineState = versionPassScopeState{
		passed:  root.loadEpoch(),
		pending: &scope.inlineEpoch,
	}
	scope.state.Store(&scope.inlineState)
	return scope
}

func (c *VersionPassCache) loadEpoch() *versionPassEpoch {
	if ep := c.epoch.Load(); ep != nil {
		return ep
	}
	ep := &versionPassEpoch{}
	if c.epoch.CompareAndSwap(nil, ep) {
		return ep
	}
	return c.epoch.Load()
}

func (c *VersionPassCache) loadScopeState(root *VersionPassCache) *versionPassScopeState {
	if st := c.state.Load(); st != nil {
		return st
	}
	st := &versionPassScopeState{
		passed:  root.loadEpoch(),
		pending: &versionPassEpoch{},
	}
	if c.state.CompareAndSwap(nil, st) {
		return st
	}
	return c.state.Load()
}

// Pass is PassVersionFromStore(store, version, latestBlockTime,
// maintenanceIntervalMs) with two short-circuits: a version observed to pass
// returns true across all later blocks, while a pending version observed by a
// BlockScope returns false for the rest of that block. A nil cache degrades to
// the plain uncached call. Calling Pass on the root cache preserves the legacy
// true-only behaviour.
func (c *VersionPassCache) Pass(store ForkStatsReader, version int32, latestBlockTime, maintenanceIntervalMs int64, nile ...bool) bool {
	if c == nil {
		return PassVersionFromStore(store, version, latestBlockTime, maintenanceIntervalMs, nile...)
	}
	root := c.root()
	var ep, pendingEp *versionPassEpoch
	if c == root {
		ep = root.loadEpoch()
	} else {
		// Single atomic load captures both passed and pending epochs from the
		// same generation so a concurrent Reset() can never mix a pre-reset
		// passed epoch with a post-reset pending epoch.
		st := c.loadScopeState(root)
		ep = st.passed
		pendingEp = st.pending
	}
	if ep.has(version) {
		return true
	}
	if pendingEp != nil && pendingEp.has(version) {
		return false
	}
	passed, err := passVersionChecked(store, version, latestBlockTime, maintenanceIntervalMs, nile...)
	if err != nil {
		// A failed read is neither a vote nor a block-scoped pending result.
		return false
	}
	if passed {
		ep.set(version)
	} else if pendingEp != nil {
		pendingEp.set(version)
	}
	return passed
}

// IsPassed reports whether version is currently memoized as passed. For tests
// and diagnostics; nil-safe.
func (c *VersionPassCache) IsPassed(version int32) bool {
	if c == nil {
		return false
	}
	return c.root().loadEpoch().has(version)
}

// Reset drops every memoized version. Called on reorg (switchFork) and failed
// apply, where a rewind below a version's activation block could revert it to
// pending; the next call then re-reads live state. nil-safe.
func (c *VersionPassCache) Reset() {
	if c == nil {
		return
	}
	root := c.root()
	root.resetMu.Lock()
	ep := &versionPassEpoch{}
	root.epoch.Store(ep)
	if c != root {
		c.state.Store(&versionPassScopeState{
			passed:  ep,
			pending: &versionPassEpoch{},
		})
	}
	root.resetMu.Unlock()
}

func (c *VersionPassCache) root() *VersionPassCache {
	if c.parent != nil {
		return c.parent
	}
	return c
}
