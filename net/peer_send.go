package net

import (
	"sync/atomic"

	"github.com/tronprotocol/go-tron/p2p"
)

type peerTrySender interface {
	TrySend(code byte, payload []byte) bool
}

// testPeerTrySendHook optionally overrides peerTrySend in unit tests so drop
// rollbacks can be verified deterministically regardless of whether the
// underlying p2p.Peer implementation exposes TrySend yet.
var testPeerTrySendHook atomic.Pointer[func(peer *p2p.Peer, code byte, payload []byte) bool]

func peerTrySend(peer *p2p.Peer, code byte, payload []byte) bool {
	if peer == nil {
		return false
	}
	if fn := testPeerTrySendHook.Load(); fn != nil && *fn != nil {
		return (*fn)(peer, code, payload)
	}
	if peer.IsClosed() {
		return false
	}
	if ts, ok := any(peer).(peerTrySender); ok {
		return ts.TrySend(code, payload)
	}
	peer.Send(code, payload)
	return !peer.IsClosed()
}
