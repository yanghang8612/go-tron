package sync

import (
	"sync"
	"time"

	"github.com/tronprotocol/go-tron/p2p"
)

// DefaultWatchdogInterval is the cadence at which the watchdog polls the
// chain for stall. Matches the literal 30s ticker the pre-refactor
// SyncService.watchdog goroutine used.
const DefaultWatchdogInterval = 30 * time.Second

// DefaultStallThreshold is how long the chain head must have sat unchanged
// before the watchdog kicks off a poll. Mirrors the pre-refactor literal
// `time.Since(ss.chain.LastInsertTime()) < 30*time.Second` check.
const DefaultStallThreshold = 30 * time.Second

// PeerSource is the subset of TronHandler the watchdog uses to find a peer
// to poll when the chain is stalled.
type PeerSource interface {
	// BestSyncCandidate returns the highest-head handshaked peer above our
	// own head, excluding `exclude` when non-nil.
	BestSyncCandidate(exclude *p2p.Peer) *p2p.Peer
	// HandshakedPeers returns every handshaked peer; used as a fallback when
	// no peer advertises a strictly-higher head (java-tron's AdvService
	// gates INVENTORY behind a ready-check so cached headNums may lag).
	HandshakedPeers() []*p2p.Peer
}

// ChainStatus reports head and last-insert time. *core.BlockChain does not
// satisfy this directly because its head accessor returns *types.Block
// (CurrentBlock().Number()); net/sync.go adapts it with a thin shim so this
// package stays free of core/types imports.
type ChainStatus interface {
	LastInsertTime() time.Time
	CurrentBlockNum() uint64
}

// PauseStatus reports whether sync is currently paused. *PauseGate satisfies
// this via its Paused() method.
type PauseStatus interface {
	Paused() bool
}

// SyncStarter is what the watchdog calls when it finds a candidate during a
// stall. *SyncService satisfies this via StartSync + IsSyncing.
type SyncStarter interface {
	StartSync(peer *p2p.Peer)
	IsSyncing() bool
	// RecoverStalledFetch re-kicks the fetch scheduler of an already-active
	// session whose head has not advanced for a full StallThreshold. The fetch
	// state machine can park itself idle without finishing — e.g. the
	// async-commit depth>2 lost wakeup where the last fillFetchSlots ran against
	// a commit-worker-lagged head and chose to wait for the local head, which
	// has since caught up. Invoked from the watchdog goroutine only (never the
	// commit worker), so it cannot wedge the commit queue.
	RecoverStalledFetch()
}

// StallRecoveryGate is an optional process-maintenance gate implemented by a
// SyncStarter. A blocked watchdog does not start or re-kick sync; the owning
// maintenance task is responsible for emitting its own progress logs.
type StallRecoveryGate interface {
	StallRecoveryBlocked() bool
}

// StallLogger formats the "Polling peer (chain stalled)" log line. Injectable
// so the watchdog can stay package-internal yet still emit through the
// hosting package's logger. nil is allowed (silent watchdog, for tests).
type StallLogger func(peer *p2p.Peer, head uint64, stalledFor time.Duration)

// Watchdog periodically checks whether the chain is stalled and, if so,
// kicks off a sync against the best candidate peer. Owns its own goroutine
// and ticker; Start launches them, Stop joins.
//
// The Interval and StallThreshold fields are exposed so tests can shrink
// them without sleeping for 30s. Production callers leave them at the
// defaults set by NewWatchdog.
type Watchdog struct {
	chain   ChainStatus
	peers   PeerSource
	pause   PauseStatus
	starter SyncStarter
	logf    StallLogger

	// Interval is the ticker cadence. Defaults to DefaultWatchdogInterval.
	Interval time.Duration
	// StallThreshold is how long the chain must have been idle before a
	// poll fires. Defaults to DefaultStallThreshold.
	StallThreshold time.Duration

	// mu guards Start/Stop's mutation of quit/done. Without it, Stop()
	// then Start() from another goroutine (or Lifecycle fan-out reorders)
	// would race on these pointer fields under -race.
	mu       sync.Mutex
	quit     chan struct{}
	done     chan struct{}
	stopping bool
}

// NewWatchdog constructs a Watchdog wired against the production
// dependencies. logf may be nil (silent watchdog, useful in tests).
func NewWatchdog(chain ChainStatus, peers PeerSource, pause PauseStatus, starter SyncStarter, logf StallLogger) *Watchdog {
	return &Watchdog{
		chain:          chain,
		peers:          peers,
		pause:          pause,
		starter:        starter,
		logf:           logf,
		Interval:       DefaultWatchdogInterval,
		StallThreshold: DefaultStallThreshold,
	}
}

// Start launches the watchdog goroutine. Idempotent — calling Start twice
// without an intervening Stop is a no-op on the second call.
func (w *Watchdog) Start() {
	w.mu.Lock()
	if w.quit != nil && !w.stopping {
		w.mu.Unlock()
		return
	}
	for w.done != nil {
		prevDone := w.done
		w.mu.Unlock()
		<-prevDone
		w.mu.Lock()
		if w.done == prevDone && w.quit == nil {
			w.done = nil
		}
		if w.quit != nil && !w.stopping {
			w.mu.Unlock()
			return
		}
	}
	w.quit = make(chan struct{})
	w.done = make(chan struct{})
	w.stopping = false
	quit, done := w.quit, w.done
	interval := w.Interval
	if interval <= 0 {
		interval = DefaultWatchdogInterval
	}
	w.mu.Unlock()
	go w.loop(quit, done, interval)
}

// Stop signals the goroutine to exit and waits for it to acknowledge.
// Safe to call multiple times; Stop on an unstarted watchdog is a no-op.
func (w *Watchdog) Stop() {
	w.mu.Lock()
	quit, done := w.quit, w.done
	if quit == nil && done == nil {
		w.mu.Unlock()
		return
	}
	firstStop := !w.stopping && quit != nil
	w.stopping = true
	w.quit = nil
	w.mu.Unlock()
	if firstStop {
		close(quit)
	}
	if done != nil {
		<-done
	}
}

func (w *Watchdog) loop(quit, done chan struct{}, interval time.Duration) {
	defer close(done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.checkIsolation()
		case <-quit:
			return
		}
	}
}

// checkIsolation recovers a stalled chain. It acts only once the head has sat
// unchanged for StallThreshold:
//
//   - No sync session active: start one against the best candidate (peer with
//     strictly-higher advertised head), falling back to any handshaked peer —
//     java-tron's AdvService gates INVENTORY behind a ready-check so cached
//     headNums can lag; polling BuildChainSummary lets it re-evaluate.
//   - A sync session IS active but its head has not advanced for the full
//     threshold: the fetch scheduler has gone idle without finishing (e.g. the
//     async-commit depth>2 lost wakeup). Re-kick it via RecoverStalledFetch
//     instead of short-circuiting on IsSyncing() — the old short-circuit left
//     such a session wedged forever, since onFetchTimeout had nothing in flight
//     to fire on either.
func (w *Watchdog) checkIsolation() {
	if w.starter == nil || w.chain == nil {
		return
	}
	if w.pause != nil && w.pause.Paused() {
		return
	}
	stalledFor := time.Since(w.chain.LastInsertTime())
	if stalledFor < w.StallThreshold {
		return
	}
	if gate, ok := w.starter.(StallRecoveryGate); ok && gate.StallRecoveryBlocked() {
		return
	}
	if w.starter.IsSyncing() {
		// Active session, head frozen past the threshold: re-kick the scheduler.
		w.starter.RecoverStalledFetch()
		return
	}
	if w.peers == nil {
		return
	}
	candidate := w.peers.BestSyncCandidate(nil)
	if candidate == nil {
		// Fall back: any handshaked peer. java-tron will respond with an
		// empty CHAIN_INVENTORY if we're already at head, so this is cheap.
		if peers := w.peers.HandshakedPeers(); len(peers) > 0 {
			candidate = peers[0]
		}
	}
	if candidate == nil {
		return
	}
	if w.logf != nil {
		w.logf(candidate, w.chain.CurrentBlockNum(), stalledFor)
	}
	if reasoned, ok := w.starter.(interface {
		StartSyncWithReason(peer *p2p.Peer, reason string)
	}); ok {
		reasoned.StartSyncWithReason(candidate, "watchdog-stall")
		return
	}
	w.starter.StartSync(candidate)
}
