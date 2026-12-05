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
	remoteNodeID string
	// remoteListenAddr is the peer's advertised host:port derived from the
	// remote TCP IP and Hello.From.Port, used to avoid dialing seeds/candidates
	// already connected inbound.
	remoteListenAddr string
	handler         Handler
	writeCh         chan msgFrame
	pbftWriteCh     chan msgFrame
	ctrlWriteCh     chan msgFrame
	writeQueueBytes atomic.Int64
	writeMu         sync.Mutex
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
	// lastSendNanos holds the UnixNano timestamp of the most recent outbound frame.
	lastSendNanos atomic.Int64
	// waitForPong and pingSentNanos track an outstanding KEEP_ALIVE_PING probe.
	pingSentNanos atomic.Int64
	waitForPong   atomic.Bool
	// latencyMu guards cumulative moving average RTT state (libp2p Channel.updateAvgLatency).
	latencyMu    sync.Mutex
	totalLatencyMs int64
	avgLatencyMs int64
	latencyCount int64
	// compress toggles CompressMessage framing (UpgradeController.supportCompress).
	// Defaults to true for backwards compatibility; SetCompress updates it from
	// negotiated libp2p handshake versions.
	compress atomic.Bool

	pingIdleTimeout     time.Duration
	pingResponseTimeout time.Duration
	keepaliveTick       time.Duration
	readTimeoutNanos    atomic.Int64

	// writeDrops and lastWriteDropSummary aggregate queue saturation warnings.
	// Send can be called concurrently by broadcast, sync, and keepalive paths,
	// so both fields must remain atomic and independent of the peer lifecycle.
	writeDrops                atomic.Uint64
	lastWriteDropSummaryNanos atomic.Int64
}

const (
	peerWriteDropSummaryInterval = time.Minute
	defaultKeepaliveTick         = 2 * time.Second
	defaultReadTimeout           = 60 * time.Second
	defaultWriteTimeout          = 15 * time.Second
	maxWriteQueueBytes           = 32 << 20
	maxKeepAlivePayloadSize      = 256
)

type msgFrame struct {
	code        byte
	payload     []byte
	queuedBytes int64
}

// NewPeer creates a new Peer wrapping a TCP connection.
func NewPeer(conn net.Conn, id string, inbound bool, handler Handler) *Peer {
	p := &Peer{
		conn:                conn,
		id:                  id,
		inbound:             inbound,
		handler:             handler,
		writeCh:             make(chan msgFrame, 256),
		pbftWriteCh:         make(chan msgFrame, 512),
		ctrlWriteCh:         make(chan msgFrame, 32),
		quit:                make(chan struct{}),
		pingIdleTimeout:     KeepAliveTimeout,
		pingResponseTimeout: KeepAliveTimeout,
		keepaliveTick:       defaultKeepaliveTick,
	}
	p.compress.Store(true)
	p.readTimeoutNanos.Store(int64(defaultReadTimeout))
	// Treat handshake completion as the "last live" event so the keepalive
	// timer doesn't immediately expire on a freshly connected peer.
	now := time.Now().UnixNano()
	p.lastSeenNanos.Store(now)
	p.lastSendNanos.Store(now)
	return p
}

// SetReadTimeout overrides the per-frame socket read timeout (0 disables it).
func (p *Peer) SetReadTimeout(d time.Duration) {
	if p == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	p.readTimeoutNanos.Store(int64(d))
}

// LastSeen returns the timestamp of the most recent valid inbound frame (or
// peer construction time if none has arrived yet).
func (p *Peer) LastSeen() time.Time {
	if p == nil {
		return time.Time{}
	}
	return time.Unix(0, p.lastSeenNanos.Load())
}

// SetCompress enables or disables post-handshake CompressMessage framing.
func (p *Peer) SetCompress(enabled bool) {
	p.compress.Store(enabled)
}

// Compress reports whether post-handshake CompressMessage framing is enabled.
func (p *Peer) Compress() bool {
	return p.compress.Load()
}

// UpdateLatency incorporates a measured RTT sample into the cumulative moving
// average latency (in milliseconds), matching libp2p Channel.updateAvgLatency.
func (p *Peer) UpdateLatency(d time.Duration) {
	if p == nil || d < 0 {
		return
	}
	ms := d.Milliseconds()
	p.latencyMu.Lock()
	p.totalLatencyMs += ms
	p.latencyCount++
	p.avgLatencyMs = p.totalLatencyMs / p.latencyCount
	p.latencyMu.Unlock()
}

// AvgLatencyMs returns the peer's cumulative moving average RTT in milliseconds.
func (p *Peer) AvgLatencyMs() int64 {
	if p == nil {
		return 0
	}
	p.latencyMu.Lock()
	defer p.latencyMu.Unlock()
	return p.avgLatencyMs
}

// ID returns the peer's identifier (typically "host:port").
func (p *Peer) ID() string { return p.id }

// Inbound returns true if the peer connected to us (vs us dialing them).
func (p *Peer) Inbound() bool { return p.inbound }

// RemoteNodeID returns the hex-encoded libp2p node ID learned during handshake.
func (p *Peer) RemoteNodeID() string {
	if p == nil {
		return ""
	}
	return p.remoteNodeID
}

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
		if p.conn != nil {
			p.conn.Close()
		}
	}
	p.wg.Wait()
}

// Close closes the connection without waiting for goroutines.
// Safe to call from within readLoop or keepaliveLoop (unlike Stop which would
// deadlock).
func (p *Peer) Close() {
	if p.closed.CompareAndSwap(false, true) {
		close(p.quit)
		if p.conn != nil {
			p.conn.Close()
		}
	}
}

func isPriorityControlCode(code byte) bool {
	switch code {
	case MsgLibp2pKeepAlivePing,
		MsgLibp2pKeepAlivePong,
		MsgLibp2pDisconnect,
		MsgDisconnect,
		MsgHello,
		MsgPing,
		MsgPong:
		return true
	default:
		return false
	}
}

func (p *Peer) sendPbft(code byte, payload []byte) bool {
	if p == nil || p.closed.Load() {
		return false
	}
	ch := p.pbftWriteCh
	if ch == nil {
		ch = p.writeCh
	}
	select {
	case ch <- msgFrame{code: code, payload: payload}:
		return true
	case <-p.quit:
		return false
	default:
		p.reportWriteDrop(code, time.Now())
		return false
	}
}

func (p *Peer) sendControl(code byte, payload []byte) bool {
	if p == nil || p.closed.Load() {
		return false
	}
	if p.ctrlWriteCh == nil {
		p.ctrlWriteCh = p.writeCh
	}
	select {
	case p.ctrlWriteCh <- msgFrame{code: code, payload: payload}:
		return true
	case <-p.quit:
		return false
	default:
		p.reportWriteDrop(code, time.Now())
		return false
	}
}

// Send queues a message for sending. Non-blocking; drops if buffer full.
func (p *Peer) Send(code byte, payload []byte) {
	if p == nil || p.closed.Load() {
		return
	}
	if isPriorityControlCode(code) {
		p.sendControl(code, payload)
		return
	}
	if code == MsgPbftMsg {
		p.sendPbft(code, payload)
		return
	}
	sz := int64(len(payload))
	if sz > 0 && p.writeQueueBytes.Add(sz) > maxWriteQueueBytes {
		p.writeQueueBytes.Add(-sz)
		p.reportWriteDrop(code, time.Now())
		return
	}
	select {
	case p.writeCh <- msgFrame{code: code, payload: payload, queuedBytes: sz}:
	case <-p.quit:
		if sz > 0 {
			p.writeQueueBytes.Add(-sz)
		}
	default:
		if sz > 0 {
			p.writeQueueBytes.Add(-sz)
		}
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
// closes the peer. The write is best-effort (sent directly on the conn under
// writeMu so concurrent writeLoop frames cannot interleave on the wire).
func (p *Peer) GoodbyeAndClose(reason p2ppb.DisconnectReason) {
	p.RecordDisconnectCause("local shutdown: " + reason.String())
	dm := BuildDisconnect(reason)
	payload, err := EncodeDisconnect(dm)
	var body []byte
	var wrapErr error
	compressed := p.compress.Load()
	if err == nil && compressed {
		body, wrapErr = WrapPostHandshake(MsgLibp2pDisconnect, payload)
	}
	if p.conn != nil {
		// Set deadline before acquiring writeMu so a blocked writeLoop unblocks
		// within 250ms instead of deadlocking shutdown.
		_ = p.conn.SetWriteDeadline(time.Now().Add(250 * time.Millisecond))
		p.writeMu.Lock()
		if !p.closed.Load() && err == nil {
			if compressed {
				if wrapErr == nil {
					if werr := WriteFrameBody(p.conn, body); werr == nil {
						TCPTraffic.AddOut(varint32Size(uint32(len(body))) + len(body))
					}
				}
			} else {
				if werr := WriteMsg(p.conn, MsgLibp2pDisconnect, payload); werr == nil {
					TCPTraffic.AddOut(varint32Size(uint32(1+len(payload))) + 1 + len(payload))
				}
			}
		}
		p.writeMu.Unlock()
	}
	p.Close()
}

func (p *Peer) readLoop() {
	defer p.wg.Done()
	defer p.disconnect()
	// The outer CompressMessage frame is consumed synchronously by
	// UnwrapPostHandshake (or copied on the uncompressed path), which gives
	// handlers independently owned bytes. Reuse ordinary frame storage across
	// this peer's serial reads, without pinning near-MaxMessageSize buffers.
	const maxReusableFrameBodyCapacity = 256 << 10
	var frameBuf []byte
	for {
		if p.conn != nil {
			if rt := time.Duration(p.readTimeoutNanos.Load()); rt > 0 {
				_ = p.conn.SetReadDeadline(time.Now().Add(rt))
			} else {
				_ = p.conn.SetReadDeadline(time.Time{})
			}
		}
		body, wireLen, err := readFrameBodyLimit(p.conn, frameBuf, MaxMessageSize)
		if err != nil {
			if wireLen > 0 {
				TCPTraffic.AddIn(wireLen)
			}
			p.RecordDisconnectCause("read: " + err.Error())
			return
		}
		TCPTraffic.AddIn(wireLen)
		var code byte
		var payload []byte
		if p.compress.Load() {
			code, payload, err = UnwrapPostHandshake(body)
			if err != nil {
				p.RecordDisconnectCause("unwrap: " + err.Error())
				peerLog.Debug("Peer frame unwrap failed", "peer", p.id, "err", err)
				return
			}
		} else {
			code = body[0]
			payload = append([]byte(nil), body[1:]...)
		}
		switch code {
		case MsgLibp2pKeepAlivePing:
			if len(payload) > maxKeepAlivePayloadSize {
				p.RecordDisconnectCause("oversized keepalive ping")
				return
			}
			p.lastSeenNanos.Store(time.Now().UnixNano())
			// Echo back as pong — include the caller's timestamp payload so the
			// remote can measure RTT if desired.
			p.sendControl(MsgLibp2pKeepAlivePong, payload)
		case MsgLibp2pKeepAlivePong:
			if len(payload) > maxKeepAlivePayloadSize {
				p.RecordDisconnectCause("oversized keepalive pong")
				return
			}
			if len(payload) > 0 {
				if _, err := ParseKeepAlive(payload); err != nil {
					p.RecordDisconnectCause("invalid keepalive pong")
					return
				}
			}
			p.lastSeenNanos.Store(time.Now().UnixNano())
			if p.waitForPong.CompareAndSwap(true, false) {
				if sent := p.pingSentNanos.Load(); sent > 0 {
					p.UpdateLatency(time.Since(time.Unix(0, sent)))
				}
			}
		case MsgLibp2pDisconnect:
			p.lastSeenNanos.Store(time.Now().UnixNano())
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
			// Accept but ignore — do not refresh idle timer on unexpected post-handshake STATUS.
		case MsgLibp2pHello:
			// A second HELLO after the handshake is unexpected; drop without refreshing idle timer.
		default:
			p.lastSeenNanos.Store(time.Now().UnixNano())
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
	defer p.Close()
	for {
		var msg msgFrame
		select {
		case msg = <-p.ctrlWriteCh:
		default:
			select {
			case msg = <-p.ctrlWriteCh:
			case msg = <-p.pbftWriteCh:
			default:
				select {
				case msg = <-p.ctrlWriteCh:
				case msg = <-p.pbftWriteCh:
				case msg = <-p.writeCh:
				case <-p.quit:
					return
				}
			}
		}
		if msg.queuedBytes > 0 {
			p.writeQueueBytes.Add(-msg.queuedBytes)
		}
		if p.compress.Load() {
			body, err := WrapPostHandshake(msg.code, msg.payload)
			if err != nil {
				p.RecordDisconnectCause("wrap: " + err.Error())
				peerLog.Warn("Peer frame wrap failed",
					"peer", p.id, "msg", MsgName(msg.code), "err", err)
				return
			}
			p.writeMu.Lock()
			if p.conn != nil {
				_ = p.conn.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
			}
			writeErr := WriteFrameBody(p.conn, body)
			p.writeMu.Unlock()
			if writeErr != nil {
				p.RecordDisconnectCause("write: " + writeErr.Error())
				return
			}
			TCPTraffic.AddOut(varint32Size(uint32(len(body))) + len(body))
		} else {
			p.writeMu.Lock()
			if p.conn != nil {
				_ = p.conn.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
			}
			writeErr := WriteMsg(p.conn, msg.code, msg.payload)
			p.writeMu.Unlock()
			if writeErr != nil {
				p.RecordDisconnectCause("write: " + writeErr.Error())
				return
			}
			TCPTraffic.AddOut(varint32Size(uint32(1+len(msg.payload))) + 1 + len(msg.payload))
		}
		p.lastSendNanos.Store(time.Now().UnixNano())
	}
}

// keepaliveLoop checks idle state every 2s, sends KEEP_ALIVE_PING after
// pingIdleTimeout of silence, and closes with PING_TIMEOUT if no PONG arrives
// within pingResponseTimeout (matching libp2p KeepAliveService).
func (p *Peer) keepaliveLoop() {
	defer p.wg.Done()
	tickDur := p.keepaliveTick
	if tickDur <= 0 {
		tickDur = defaultKeepaliveTick
	}
	idleTimeout := p.pingIdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = KeepAliveTimeout
	}
	responseTimeout := p.pingResponseTimeout
	if responseTimeout <= 0 {
		responseTimeout = KeepAliveTimeout
	}

	tick := time.NewTicker(tickDur)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			now := time.Now()
			if p.waitForPong.Load() {
				pingSent := time.Unix(0, p.pingSentNanos.Load())
				if now.Sub(pingSent) > responseTimeout {
					peerLog.Info("Peer keepalive ping timeout, closing",
						"peer", p.id, "since", now.Sub(pingSent))
					p.GoodbyeAndClose(p2ppb.DisconnectReason_PING_TIMEOUT)
					return
				}
				continue
			}

			lastSend := time.Unix(0, p.lastSendNanos.Load())
			lastSeen := time.Unix(0, p.lastSeenNanos.Load())
			if now.Sub(lastSend) > idleTimeout || now.Sub(lastSeen) > idleTimeout {
				ka := BuildKeepAlive()
				if payload, err := EncodeKeepAlive(ka); err == nil {
					if p.sendControl(MsgLibp2pKeepAlivePing, payload) {
						p.pingSentNanos.Store(now.UnixNano())
						p.waitForPong.Store(true)
					}
				}
			}
		case <-p.quit:
			return
		}
	}
}

func (p *Peer) disconnect() {
	if p.closed.CompareAndSwap(false, true) {
		close(p.quit)
		if p.conn != nil {
			p.conn.Close()
		}
	}
	if p.handler != nil {
		p.handler.OnPeerDisconnected(p)
	}
}
