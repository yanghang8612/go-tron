package net

import (
	"sync/atomic"

	"github.com/tronprotocol/go-tron/p2p"
)

type peerTrySender interface {
	TrySend(code byte, payload []byte) bool
}

type peerPreparedTrySender interface {
	TrySendPrepared(msg *p2p.PreparedMsg) bool
}

var (
	_ peerTrySender         = (*p2p.Peer)(nil)
	_ peerPreparedTrySender = (*p2p.Peer)(nil)
)

// testPeerTrySendHook optionally overrides peerTrySend and peerTrySendPrepared
// in unit tests so drop rollbacks can be verified deterministically.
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
	return peer.TrySend(code, payload)
}

func peerTrySendPrepared(peer *p2p.Peer, msg *p2p.PreparedMsg) bool {
	if peer == nil || msg == nil {
		return false
	}
	if fn := testPeerTrySendHook.Load(); fn != nil && *fn != nil {
		return (*fn)(peer, msg.Code(), msg.Payload())
	}
	if peer.IsClosed() {
		return false
	}
	return peer.TrySendPrepared(msg)
}
