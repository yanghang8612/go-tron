package p2p

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

// Peer represents a connected remote node.
type Peer struct {
	conn    net.Conn
	id      string
	inbound bool
	// remoteNodeID is the hex-encoded libp2p node ID learned during handshake.
	// It is used by Server to reject duplicate connections to the same node,
	// including cases where the same endpoint is discovered under different
	// address strings.
	remoteNodeID    string
	handler         Handler
	writeCh         chan msgFrame
	quit            chan struct{}
	closed          atomic.Bool
	disconnectCause atomic.Pointer[string]
	wg              sync.WaitGroup

	// lastSeenNanos holds the UnixNano timestamp of the most recent valid
	// inbound post-handshake frame (or the handshake completion time if no
	// frame has arrived yet). It is written and read atomically so no mutex is
	// needed.
	// Note: UnixNano does not overflow for any plausible clock value in the
	// range [1678, 2262] CE, which covers all expected production use.
	lastSeenNanos atomic.Int64

	// writeDrops and lastWriteDropSummary aggregate queue saturation warnings.
	// Send can be called concurrently by broadcast, sync, and keepalive paths,
	// so both fields must remain atomic and independent of the peer lifecycle.
	writeDrops                atomic.Uint64
	lastWriteDropSummaryNanos atomic.Int64
}

const peerWriteDropSummaryInterval = time.Minute

type msgFrame struct {
	code    byte
	payload []byte
}

// NewPeer creates a new Peer wrapping a TCP connection.
func NewPeer(conn net.Conn, id string, inbound bool, handler Handler) *Peer {
	p := &Peer{
		conn:    conn,
		id:      id,
		inbound: inbound,
		handler: handler,
		writeCh: make(chan msgFrame, 256),
		quit:    make(chan struct{}),
	}
	// Treat handshake completion as the "last live" event so the keepalive
	// timer doesn't immediately expire on a freshly connected peer.
	p.lastSeenNanos.Store(time.Now().UnixNano())
	return p
}

// ID returns the peer's identifier (typically "host:port").
func (p *Peer) ID() string { return p.id }

// Inbound returns true if the peer connected to us (vs us dialing them).
func (p *Peer) Inbound() bool { return p.inbound }

// RecordDisconnectCause stores the first concrete reason observed while the
// connection is closing. A later EOF must not overwrite an application or
// libp2p DISCONNECT that was already decoded.
func (p *Peer) RecordDisconnectCause(cause string) {
	if cause == "" {
		return
	}
	value := new(string)
	*value = cause
	p.disconnectCause.CompareAndSwap(nil, value)
}

// DisconnectCause returns the first recorded connection-close reason.
func (p *Peer) DisconnectCause() string {
	if value := p.disconnectCause.Load(); value != nil {
		return *value
	}
	return ""
}

// Start launches the read, write, and keepalive goroutines.
func (p *Peer) Start() {
	p.wg.Add(3)
	go p.readLoop()
	go p.writeLoop()
	go p.keepaliveLoop()
}

// Stop gracefully shuts down the peer and waits for goroutines to exit.
func (p *Peer) Stop() {
	if p.closed.CompareAndSwap(false, true) {
		close(p.quit)
		p.conn.Close()
	}
	p.wg.Wait()
}

// Close closes the connection without waiting for goroutines.
// Safe to call from within readLoop or keepaliveLoop (unlike Stop which would
// deadlock).
func (p *Peer) Close() {
	if p.closed.CompareAndSwap(false, true) {
		close(p.quit)
		p.conn.Close()
	}
}

// Send queues a message for sending. Non-blocking; drops if buffer full.
func (p *Peer) Send(code byte, payload []byte) {
	select {
	case p.writeCh <- msgFrame{code, payload}:
	case <-p.quit:
	default:
		p.reportWriteDrop(code, time.Now())
	}
}

func (p *Peer) reportWriteDrop(code byte, now time.Time) {
	if p == nil {
		return
	}
	peerLog.Debug("Peer write queue saturated",
		"peer", p.id, "msg", MsgName(code), "code", fmt.Sprintf("0x%02x", code))
	p.writeDrops.Add(1)
	last := p.lastWriteDropSummaryNanos.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < peerWriteDropSummaryInterval {
		return
	}
	if !p.lastWriteDropSummaryNanos.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	peerLog.Warn("Peer write queue drops",
		"peer", p.id,
		"droppedSinceLastReport", p.writeDrops.Swap(0),
		"sampleMsg", MsgName(code),
		"sampleCode", fmt.Sprintf("0x%02x", code))
}

// GoodbyeAndClose sends a DISCONNECT message with the given reason and then
// closes the peer. The write is best-effort (sent directly on the conn to
// bypass the write buffer which may be full or draining).
func (p *Peer) GoodbyeAndClose(reason p2ppb.DisconnectReason) {
	p.RecordDisconnectCause("local shutdown: " + reason.String())
	// Shutdown must not wait indefinitely behind a wedged remote or an existing
	// blocked writer. The disconnect frame is tiny; a live TCP peer accepts it
	// immediately, while the deadline preserves Stop's bounded behaviour.
	_ = p.conn.SetWriteDeadline(time.Now().Add(250 * time.Millisecond))
	dm := BuildDisconnect(reason)
	if payload, err := EncodeDisconnect(dm); err == nil {
		if body, err := WrapPostHandshake(MsgLibp2pDisconnect, payload); err == nil {
			_ = WriteFrameBody(p.conn, body)
		}
	}
	p.Close()
}

func (p *Peer) readLoop() {
	defer p.wg.Done()
	defer p.disconnect()
	// The outer CompressMessage frame is consumed synchronously by
	// UnwrapPostHandshake, which gives handlers independently owned protobuf or
	// snappy bytes. Reuse ordinary frame storage across this peer's serial reads,
	// but do not pin an adversarial near-MaxMessageSize frame for its lifetime.
	const maxReusableFrameBodyCapacity = 256 << 10
	var frameBuf []byte
	for {
		// Post-handshake: every frame is a CompressMessage wrapping [code][payload].
		body, err := readFrameBodyInto(p.conn, frameBuf)
		if err != nil {
			p.RecordDisconnectCause("read: " + err.Error())
			return
		}
		code, payload, err := UnwrapPostHandshake(body)
		if err != nil {
			p.RecordDisconnectCause("unwrap: " + err.Error())
			peerLog.Debug("Peer frame unwrap failed", "peer", p.id, "err", err)
			return
		}
		p.lastSeenNanos.Store(time.Now().UnixNano())
		switch code {
		case MsgLibp2pKeepAlivePing:
			// Echo back as pong — include the caller's timestamp payload so the
			// remote can measure RTT if desired.
			p.Send(MsgLibp2pKeepAlivePong, payload)
		case MsgLibp2pKeepAlivePong:
			// lastSeenNanos was refreshed above; no separate pong timestamp is
			// needed for liveness.
		case MsgLibp2pDisconnect:
			// Peer told us to go away; close gracefully.
			if msg, err := ParseDisconnect(payload); err == nil {
				p.RecordDisconnectCause("libp2p disconnect: " + msg.Reason.String())
				peerLog.Info("Peer libp2p disconnect", "peer", p.id, "reason", msg.Reason.String())
			} else {
				p.RecordDisconnectCause("invalid libp2p disconnect: " + err.Error())
				peerLog.Info("Peer libp2p disconnect", "peer", p.id, "err", err)
			}
			return
		case MsgLibp2pStatus:
			// Accept but ignore — application layer doesn't consume this yet.
		case MsgLibp2pHello:
			// A second HELLO after the handshake is unexpected; drop silently.
		default:
			p.handler.OnMessage(p, code, payload)
		}
		if cap(body) <= maxReusableFrameBodyCapacity {
			frameBuf = body[:0]
		} else {
			frameBuf = nil
		}
	}
}

func (p *Peer) writeLoop() {
	defer p.wg.Done()
	for {
		select {
		case msg := <-p.writeCh:
			// Post-handshake: wrap every frame in a CompressMessage.
			body, err := WrapPostHandshake(msg.code, msg.payload)
			if err != nil {
				peerLog.Warn("Peer frame wrap failed",
					"peer", p.id, "msg", MsgName(msg.code), "err", err)
				return
			}
			if err := WriteFrameBody(p.conn, body); err != nil {
				return
			}
		case <-p.quit:
			return
		}
	}
}

// keepaliveLoop sends KEEP_ALIVE_PING every KeepAliveTimeout/2 and closes the
// peer if no valid inbound frame has been received within 2*KeepAliveTimeout.
func (p *Peer) keepaliveLoop() {
	defer p.wg.Done()
	// Fire pings at roughly half the timeout so we get a pong before the peer
	// would consider us dead.
	tick := time.NewTicker(KeepAliveTimeout / 2)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			lastSeen := time.Unix(0, p.lastSeenNanos.Load())
			if time.Since(lastSeen) > 2*KeepAliveTimeout {
				peerLog.Info("Peer keepalive timeout, closing",
					"peer", p.id, "since", time.Since(lastSeen))
				p.RecordDisconnectCause("keepalive timeout")
				p.Close()
				return
			}
			ka := BuildKeepAlive()
			payload, err := EncodeKeepAlive(ka)
			if err == nil {
				p.Send(MsgLibp2pKeepAlivePing, payload)
			}
		case <-p.quit:
			return
		}
	}
}

func (p *Peer) disconnect() {
	if p.closed.CompareAndSwap(false, true) {
		close(p.quit)
		p.conn.Close()
	}
	p.handler.OnPeerDisconnected(p)
}
