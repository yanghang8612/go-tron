package core

import "sync"

// proposalScanCache remembers the set of proposal IDs that have reached a
// terminal (APPROVED/DISAPPROVED/CANCELED) state on the canonical chain, so the
// per-maintenance ProcessProposals scan can skip re-reading and re-decoding
// them. On a long fast-sync the proposal index grows without bound while only a
// handful of proposals are ever PENDING at a boundary; without this cache every
// maintenance boundary re-reads + JSON-decodes every terminal proposal it has
// already resolved (measured at ~8% of total sync CPU on a Nile node, 2026-06-11).
//
// Correctness rests on a single invariant: on a linear chain a proposal's
// terminal state is permanent. ProcessProposals is the only writer that moves a
// proposal PENDING→terminal, and the ProposalApprove/ProposalDelete actuators
// reject already-terminal proposals (and never resurrect one to PENDING), so a
// cached ID is guaranteed to still read as terminal — meaning the read it skips
// would only have produced a `continue`. The single event that can un-terminal a
// proposal is a reorg that rewinds past its resolution; switchFork calls reset()
// so the cache only ever reflects committed canonical state. A failed block
// apply likewise reset()s (the marks it made may belong to abandoned state).
//
// The cache is node-local and never part of consensus state: it changes which
// proposals get re-read, never the outcome of any proposal. It is therefore
// safe to leave nil (every method is nil-receiver safe), which the block
// producer path does — the cache only pays off when replaying many boundaries.
type proposalTerminalKind uint8

const (
	proposalTerminalNone proposalTerminalKind = iota
	// proposalTerminalProcessed marks APPROVED/DISAPPROVED proposals, which
	// terminate java-tron ProposalController.processProposals's descending scan
	// with a `break` (matching ProposalCapsule.hasProcessed()).
	proposalTerminalProcessed
	// proposalTerminalCanceled marks CANCELED proposals, which the descending
	// scan skips with `continue` (matching ProposalCapsule.hasCanceled()).
	proposalTerminalCanceled
)

type proposalScanCache struct {
	mu       sync.Mutex
	terminal map[int64]proposalTerminalKind
}

func newProposalScanCache() *proposalScanCache {
	return &proposalScanCache{terminal: make(map[int64]proposalTerminalKind)}
}

// terminalKind returns the recorded terminal kind for id, or
// proposalTerminalNone if uncached or on a nil receiver.
func (c *proposalScanCache) terminalKind(id int64) proposalTerminalKind {
	if c == nil {
		return proposalTerminalNone
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.terminal[id]
}

// isTerminal reports whether id was recorded as terminal (either processed or
// canceled). A nil cache always reports false.
func (c *proposalScanCache) isTerminal(id int64) bool {
	return c.terminalKind(id) != proposalTerminalNone
}

// markProcessed records that id reached APPROVED/DISAPPROVED. No-op on nil.
func (c *proposalScanCache) markProcessed(id int64) {
	c.markKind(id, proposalTerminalProcessed)
}

// markCanceled records that id reached CANCELED. No-op on nil.
func (c *proposalScanCache) markCanceled(id int64) {
	c.markKind(id, proposalTerminalCanceled)
}

// markTerminal records that id reached a processed terminal state. No-op on nil.
func (c *proposalScanCache) markTerminal(id int64) {
	c.markKind(id, proposalTerminalProcessed)
}

func (c *proposalScanCache) markKind(id int64, kind proposalTerminalKind) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.terminal == nil {
		c.terminal = make(map[int64]proposalTerminalKind)
	}
	c.terminal[id] = kind
}

// reset drops every recorded id. Called whenever cached marks may no longer
// reflect committed canonical state (reorg rewind, failed block apply). The
// next boundary re-reads from state and lazily re-populates. No-op on nil.
func (c *proposalScanCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.terminal = nil
}
