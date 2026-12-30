package snapshots

import (
	"errors"
	"os"
	"sync"
)

// Physical retirement and history readers share this gate. A read lease pins
// the complete immutable manifest view until the query/build releases it.
// Retirement never waits for a potentially long query and can retry later.
var historyReadLeaseGate sync.RWMutex

var ErrHistoryReadLeaseBusy = errors.New("snapshots: history file retirement in progress")

// PinHistoryReadView fixes both the cold manifest used by the reader and its
// file-retention lease. It deliberately does not fall back to a changing
// Manager: a missing manifest means no cold history is yet published.
func (m *Manager) PinHistoryReadView() (*Manager, func(), error) {
	if m == nil {
		return nil, nil, errors.New("snapshots: nil history manager")
	}
	if !historyReadLeaseGate.TryRLock() {
		return nil, nil, ErrHistoryReadLeaseBusy
	}
	release := sync.OnceFunc(historyReadLeaseGate.RUnlock)
	transferred := false
	defer func() {
		if !transferred {
			release()
		}
	}()
	// Capture before the manifest so an old pinned view can never populate
	// proofs under the epoch of a later rewind.
	epoch := m.historyResetEpoch.Load()
	manifest, err := m.currentManifest()
	if os.IsNotExist(err) {
		transferred = true
		return nil, release, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if manifest == nil {
		transferred = true
		return nil, release, nil
	}
	// currentManifest is manager-owned, validated and immutable. Reuse its
	// existing path/companion index while the lease pins its files; the public
	// OpenPinnedManager still detaches externally mutable input.
	pinned := newPinnedManager(m.dir, manifest, m.chainVerificationCache)
	pinned.historyResetEpoch.Store(epoch)
	txBoundsCache := m.getTxRangeBoundsCache()
	func() {
		m.mu.RLock()
		defer m.mu.RUnlock()
		pinned.coldRangeCache = m.coldRangeCache
		pinned.immutableReadCache = m.immutableReadCache
		pinned.txRangeBoundsCache = txBoundsCache
		pinned.onTxRangeSegmentProbe = m.onTxRangeSegmentProbe
		pinned.eventCanonicalVerifier = m.eventCanonicalVerifier
		pinned.eventCanonicalScope = m.eventCanonicalScope
		pinned.eventLogTxHashResolver = m.eventLogTxHashResolver
	}()
	transferred = true
	return pinned, release, nil
}

// tryHistoryRetirement serializes every physical deletion of a published
// history segment with in-process read leases. A busy result is a harmless
// deferral: the retired metadata and files remain durable for a later pass.
func tryHistoryRetirement() (func(), bool) {
	if !historyReadLeaseGate.TryLock() {
		return nil, false
	}
	return historyReadLeaseGate.Unlock, true
}
