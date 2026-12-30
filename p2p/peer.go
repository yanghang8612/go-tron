package p2p

import (
	"bufio"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

// writeBudget bounds pending outbound TCP bytes per peer and globally across a
// Server, matching libp2p release-v2.3.0 WriteBufferHandler.Budget. Slow peers
// whose queued/in-flight writes exceed the per-peer or global limit are closed
// asynchronously outside the budget lock so they cannot pin memory indefinitely.
type writeBudget struct {
	mu          sync.Mutex
	peerLimit   int64
	globalLimit int64
	perPeer     map[*Peer]int64
	closing     map[*Peer]bool
	total       int64
	evicting    *Peer
}

func newWriteBudget(peerLimit, globalLimit int64) *writeBudget {
	return &writeBudget{
		peerLimit:   peerLimit,
		globalLimit: globalLimit,
		perPeer:     make(map[*Peer]int64),
		closing:     make(map[*Peer]bool),
	}
}

func (b *writeBudget) reserve(p *Peer, sz int64) (bool, *Peer) {
	if b == nil || p == nil || sz <= 0 {
		return true, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closing[p] || p.closed.Load() || p.goodbye.Load() || p.writerExited.Load() {
		return false, nil
	}
	nextPeer := b.perPeer[p] + sz
	if b.peerLimit > 0 && nextPeer > b.peerLimit {
		b.closing[p] = true
		if b.evicting == nil {
			b.evicting = p
		}
		return false, p
	}
	b.perPeer[p] = nextPeer
	b.total += sz
	victim := b.selectVictimLocked()
	if victim == p {
		// Self-eviction on global-budget exhaustion: roll back this frame's
		// reservation atomically while keeping closing/evicting marked so
		// TrySend/TrySendPrepared returns false instead of falsely reporting acceptance.
		if prevPeer := nextPeer - sz; prevPeer <= 0 {
			delete(b.perPeer, p)
		} else {
			b.perPeer[p] = prevPeer
		}
		b.total -= sz
		if b.total < 0 {
			b.total = 0
		}
		return false, p
	}
	return true, victim
}

func (b *writeBudget) release(p *Peer, sz int64) *Peer {
	if b == nil || p == nil || sz <= 0 {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	cur := b.perPeer[p]
	if cur <= 0 {
		return b.selectVictimLocked()
	}
	if sz > cur {
		sz = cur
	}
	cur -= sz
	b.total -= sz
	if b.total < 0 {
		b.total = 0
	}
	if cur == 0 {
		delete(b.perPeer, p)
		// Preserve b.closing[p] until terminal releasePeer(p) runs so draining
		// an earlier write cannot reopen a peer already selected for eviction.
		if b.evicting == p {
			b.evicting = nil
		}
	} else {
		b.perPeer[p] = cur
	}
	return b.selectVictimLocked()
}

func (b *writeBudget) releasePeer(p *Peer) *Peer {
	if p == nil {
		return nil
	}
	if b == nil {
		p.writerExited.Store(true)
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	// Linearize writerExited under b.mu so no concurrent reserve can ever
	// succeed after releasePeer clears this peer's budget accounting.
	p.writerExited.Store(true)
	if cur := b.perPeer[p]; cur > 0 {
		b.total -= cur
		if b.total < 0 {
			b.total = 0
		}
		delete(b.perPeer, p)
	}
	delete(b.closing, p)
	if b.evicting == p {
		b.evicting = nil
	}
	return b.selectVictimLocked()
}

func (b *writeBudget) selectVictimLocked() *Peer {
	if b.globalLimit <= 0 || b.evicting != nil || b.total < b.globalLimit {
		return nil
	}
	var largest *Peer
	var largestBytes int64
	for peer, pending := range b.perPeer {
		if b.closing[peer] || peer.closed.Load() {
			continue
		}
		if largest == nil || pending > largestBytes {
			largest = peer
			largestBytes = pending
		}
	}
	if largest != nil {
		b.closing[largest] = true
		b.evicting = largest
	}
	return largest
}

func frameBudgetBytes(payload []byte) int64 {
	bodyLen := uint32(1 + len(payload))
	return int64(varint32Size(bodyLen)) + int64(bodyLen)
}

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
	remoteListenAddr        string
	handler                 Handler
	writeCh                 chan msgFrame
	pbftWriteCh             chan msgFrame
	ctrlWriteCh             chan msgFrame
	writeQueueBytes         atomic.Int64
	budget                  *writeBudget
	sendMu                  sync.Mutex // serializes enqueue publication + writeQueueBytes against terminal writer cleanup (lock order: sendMu -> budget.mu)
	writeMu                 sync.Mutex
	deadlineMu              sync.Mutex // serializes goodbye flag + goodbyeDone + conn.SetWriteDeadline + auto-cleanup close ownership
	goodbye                 atomic.Bool
	goodbyeDone             chan struct{}
	started                 atomic.Bool
	writerExited            atomic.Bool
	quit                    chan struct{}
	closed                  atomic.Bool
	disconnectCause         atomic.Pointer[string]
	wg                      sync.WaitGroup
	peerWG                  *sync.WaitGroup // optional server-level WaitGroup tracking loops through OnPeerDisconnected
	preDeadlineHook         func()          // optional test hook called under writeMu just before deadlineMu.Lock in writeLoop
	afterReserveHook        func()          // optional test hook called under sendMu immediately after budget.reserve succeeds in enqueue
	beforeWriterCleanupHook func()          // optional test hook called right before sendMu.Lock in finishWriterCleanup
	onGoodbyeWaitHook       func()          // optional test hook called right before <-done in closeForAutoCleanup(true)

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
	latencyMu      sync.Mutex
	totalLatencyMs int64
	avgLatencyMs   int64
	latencyCount   int64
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
	// defaultWriteTimeout matches libp2p 2.3.0 WriteBufferHandler (10s).
	defaultWriteTimeout = 10 * time.Second
	// defaultMaxPeerWriteBytes bounds pending+in-flight outbound bytes for one peer.
	defaultMaxPeerWriteBytes = 64 << 20
	// defaultMaxGlobalWriteBytes bounds pending+in-flight outbound bytes across all peers.
	defaultMaxGlobalWriteBytes = 256 << 20
	maxKeepAlivePayloadSize    = 256
	// inboundKeepAlivePingRate caps inbound KEEP_ALIVE_PING to 1/s per peer
	// (matching libp2p 2.3.0 Channel.pingRateLimiter).
	inboundKeepAlivePingRate = 1.0
	// peerReadBufferSize is the persistent post-handshake bufio.Reader size per peer,
	// avoiding 1-byte TCP Read syscalls for varint32 frame headers.
	peerReadBufferSize = 8 << 10
	// maxReusableFrameBodyCapacity bounds peer-local reusable read/write buffers.
	maxReusableFrameBodyCapacity = 256 << 10
)

type msgFrame struct {
	code        byte
	payload     []byte
	prepared    *PreparedMsg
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
		budget:              newWriteBudget(defaultMaxPeerWriteBytes, 0),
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

// IsClosed reports whether the peer connection has been closed or is shutting down.
func (p *Peer) IsClosed() bool {
	return p == nil || p.closed.Load()
}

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
	// Serialize the transition with Close so cleanup belongs either to
	// the pre-start closer or to the writer, and Stop cannot miss wg.Add.
	p.deadlineMu.Lock()
	defer p.deadlineMu.Unlock()
	if p.closed.Load() || p.goodbye.Load() || p.started.Load() {
		return
	}
	p.started.Store(true)
	p.wg.Add(3)
	if p.peerWG != nil {
		p.peerWG.Add(3)
	}
	go p.readLoop()
	go p.writeLoop()
	go p.keepaliveLoop()
}

func (p *Peer) doneLoop() {
	p.wg.Done()
	if p.peerWG != nil {
		p.peerWG.Done()
	}
}

// Stop gracefully shuts down the peer and waits for goroutines to exit.
func (p *Peer) Stop() {
	if p == nil {
		return
	}
	p.Close()
	p.wg.Wait()
}

func (p *Peer) finishWriterCleanup() {
	if p == nil {
		return
	}
	if hook := p.beforeWriterCleanupHook; hook != nil {
		hook()
	}
	p.sendMu.Lock()
	p.writerExited.Store(true)
	p.writeQueueBytes.Store(0)
	victim := p.budget.releasePeer(p)
	p.sendMu.Unlock()
	if victim != nil {
		p.evictForWriteBudget(victim)
	}
}

// closeConnNow finalizes peer closure after the caller has won the p.closed CAS.
// Must NOT be called while holding p.deadlineMu or p.writeMu.
func (p *Peer) closeConnNow() {
	close(p.quit)
	if p.conn != nil {
		p.conn.Close()
	}
	if !p.started.Load() {
		p.finishWriterCleanup()
	}
}

// closeForAutoCleanup atomically coordinates automatic loop teardown (readLoop
// disconnect and writeLoop exit) with GoodbyeAndClose under p.deadlineMu so
// automatic cleanup cannot close p.conn after goodbye has claimed ownership.
func (p *Peer) closeForAutoCleanup(waitForGoodbye bool) {
	if p == nil {
		return
	}
	p.deadlineMu.Lock()
	if p.goodbye.Load() {
		done := p.goodbyeDone
		p.deadlineMu.Unlock()
		if waitForGoodbye && done != nil {
			if hook := p.onGoodbyeWaitHook; hook != nil {
				hook()
			}
			<-done
		}
		return
	}
	wonClose := p.closed.CompareAndSwap(false, true)
	p.deadlineMu.Unlock()
	if wonClose {
		p.closeConnNow()
	}
}

// Close closes the connection without waiting for goroutines or goodbye.
// Safe to call from within readLoop or keepaliveLoop (unlike Stop which would
// deadlock).
func (p *Peer) Close() {
	if p == nil {
		return
	}
	p.deadlineMu.Lock()
	wonClose := p.closed.CompareAndSwap(false, true)
	p.deadlineMu.Unlock()
	if wonClose {
		p.closeConnNow()
	}
}

func isPriorityControlCode(code byte) bool {
	switch code {
	case MsgLibp2pKeepAlivePing,
		MsgLibp2pKeepAlivePong,
		MsgLibp2pDisconnect,
		MsgDisconnect,
		MsgHello:
		return true
	default:
		return false
	}
}

func (p *Peer) evictForWriteBudget(victim *Peer) {
	if victim == nil {
		return
	}
	victim.RecordDisconnectCause("pending outbound write budget exceeded")
	peerLog.Warn("Close peer, pending outbound data limit exceeded", "peer", victim.id)
	go victim.Close()
}

func (p *Peer) enqueue(ch chan msgFrame, frame msgFrame) bool {
	if p == nil {
		return false
	}
	sz := frame.queuedBytes
	p.sendMu.Lock()
	if p.closed.Load() || p.goodbye.Load() || p.writerExited.Load() {
		p.sendMu.Unlock()
		return false
	}
	ok, victim := p.budget.reserve(p, sz)
	if !ok {
		p.sendMu.Unlock()
		p.evictForWriteBudget(victim)
		return false
	}
	if hook := p.afterReserveHook; hook != nil {
		hook()
	}
	p.writeQueueBytes.Add(sz)
	select {
	case ch <- frame:
		p.sendMu.Unlock()
		if victim != nil {
			p.evictForWriteBudget(victim)
		}
		return true
	default:
		p.writeQueueBytes.Add(-sz)
		relVictim := p.budget.release(p, sz)
		p.sendMu.Unlock()
		if victim != nil {
			p.evictForWriteBudget(victim)
		}
		if relVictim != nil {
			p.evictForWriteBudget(relVictim)
		}
		p.reportWriteDrop(frame.code, time.Now())
		return false
	}
}

func (p *Peer) enqueueFrame(ch chan msgFrame, code byte, payload []byte) bool {
	if p == nil || p.closed.Load() || p.goodbye.Load() || p.writerExited.Load() {
		return false
	}
	sz := frameBudgetBytes(payload)
	return p.enqueue(ch, msgFrame{code: code, payload: payload, queuedBytes: sz})
}

func (p *Peer) sendPbft(code byte, payload []byte) bool {
	if p == nil || p.closed.Load() || p.goodbye.Load() {
		return false
	}
	ch := p.pbftWriteCh
	if ch == nil {
		ch = p.writeCh
	}
	return p.enqueueFrame(ch, code, payload)
}

func (p *Peer) sendControl(code byte, payload []byte) bool {
	if p == nil || p.closed.Load() || p.goodbye.Load() {
		return false
	}
	ch := p.ctrlWriteCh
	if ch == nil {
		ch = p.writeCh
	}
	return p.enqueueFrame(ch, code, payload)
}

func (p *Peer) channelForCode(code byte) chan msgFrame {
	if isPriorityControlCode(code) {
		if p.ctrlWriteCh != nil {
			return p.ctrlWriteCh
		}
		return p.writeCh
	}
	if code == MsgPbftMsg {
		if p.pbftWriteCh != nil {
			return p.pbftWriteCh
		}
		return p.writeCh
	}
	return p.writeCh
}

func (p *Peer) enqueuePreparedFrame(ch chan msgFrame, msg *PreparedMsg) bool {
	if p == nil || msg == nil || p.closed.Load() || p.goodbye.Load() || p.writerExited.Load() {
		return false
	}
	return p.enqueue(ch, msgFrame{code: msg.code, prepared: msg, queuedBytes: msg.queuedBytes})
}

// TrySendPrepared queues a pre-prepared message for sending and reports whether
// it was accepted. Per-peer queues, priority lanes, outbound byte budgets, and
// traffic accounting remain independent across peers while transport wrapping
// and Snappy compression run at most once per PreparedMsg.
func (p *Peer) TrySendPrepared(msg *PreparedMsg) bool {
	if p == nil || msg == nil || p.closed.Load() || p.goodbye.Load() {
		return false
	}
	return p.enqueuePreparedFrame(p.channelForCode(msg.code), msg)
}

// SendPrepared queues a pre-prepared message for sending (non-blocking).
func (p *Peer) SendPrepared(msg *PreparedMsg) {
	_ = p.TrySendPrepared(msg)
}

// TrySend queues a message for sending and reports whether it was accepted.
// Non-blocking; returns false if the peer is closed/closing, the frame queue is
// full, or the pending outbound byte budget is exceeded.
func (p *Peer) TrySend(code byte, payload []byte) bool {
	if p == nil || p.closed.Load() || p.goodbye.Load() {
		return false
	}
	if isPriorityControlCode(code) {
		return p.sendControl(code, payload)
	}
	if code == MsgPbftMsg {
		return p.sendPbft(code, payload)
	}
	return p.enqueueFrame(p.writeCh, code, payload)
}

// Send queues a message for sending. Non-blocking; drops if frame queue is full,
// and closes slow peers that exceed the pending outbound byte budget.
func (p *Peer) Send(code byte, payload []byte) {
	_ = p.TrySend(code, payload)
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
	if p == nil {
		return
	}
	p.RecordDisconnectCause("local shutdown: " + reason.String())
	if p.conn == nil {
		p.Close()
		return
	}

	deadline := time.Now().Add(250 * time.Millisecond)
	p.deadlineMu.Lock()
	if p.closed.Load() && !p.goodbye.Load() {
		p.deadlineMu.Unlock()
		return
	}
	if p.goodbyeDone == nil {
		p.goodbyeDone = make(chan struct{})
	}
	done := p.goodbyeDone
	first := !p.goodbye.Swap(true)
	if first && !p.closed.Load() {
		// Set deadline atomically with p.goodbye under deadlineMu so a concurrent
		// writeLoop cannot overwrite it to defaultWriteTimeout (10s).
		_ = p.conn.SetWriteDeadline(deadline)
	}
	p.deadlineMu.Unlock()
	if !first {
		// Another caller is already writing goodbye and closing the socket; wait
		// until it completes so we never close p.conn before the DISCONNECT frame.
		<-done
		return
	}
	defer close(done)

	dm := BuildDisconnect(reason)
	payload, err := EncodeDisconnect(dm)
	var body []byte
	var wrapErr error
	compressed := p.compress.Load()
	if err == nil && compressed {
		body, wrapErr = WrapPostHandshake(MsgLibp2pDisconnect, payload)
	}

	p.writeMu.Lock()
	if !p.closed.Load() && err == nil {
		_ = p.conn.SetWriteDeadline(deadline)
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
	p.Close()
}

func validKeepAlive(payload []byte, now time.Time) bool {
	if len(payload) > maxKeepAlivePayloadSize {
		return false
	}
	ka, err := ParseKeepAlive(payload)
	return err == nil && ka.Timestamp > 0 && ka.Timestamp <= now.Add(NetworkTimeDiff).UnixMilli()
}

func (p *Peer) readLoop() {
	defer p.doneLoop()
	defer p.disconnect()
	if p.conn == nil {
		p.RecordDisconnectCause("read: nil connection")
		return
	}
	// The outer CompressMessage frame is consumed synchronously by
	// UnwrapPostHandshake (or copied on the uncompressed path), which gives
	// handlers independently owned bytes. Reuse ordinary frame storage across
	// this peer's serial reads, without pinning near-MaxMessageSize buffers.
	br := bufio.NewReaderSize(p.conn, peerReadBufferSize)
	var frameBuf []byte
	pingTokens := inboundKeepAlivePingRate
	lastPingRefill := time.Now()
	for {
		// Stop immediately if a prior handler or concurrent shutdown closed the
		// peer, even if bufio.Reader still holds coalesced frames in memory.
		if p.closed.Load() || p.goodbye.Load() {
			return
		}
		if rt := time.Duration(p.readTimeoutNanos.Load()); rt > 0 {
			_ = p.conn.SetReadDeadline(time.Now().Add(rt))
		} else {
			_ = p.conn.SetReadDeadline(time.Time{})
		}
		body, wireLen, err := readFrameBodyLimit(br, frameBuf, MaxMessageSize)
		if err != nil {
			if wireLen > 0 {
				TCPTraffic.AddIn(wireLen)
			}
			p.RecordDisconnectCause("read: " + err.Error())
			return
		}
		TCPTraffic.AddIn(wireLen)
		if p.closed.Load() || p.goodbye.Load() {
			return
		}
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
		if code == MsgLibp2pKeepAlivePing || code == MsgLibp2pKeepAlivePong {
			if !validKeepAlive(payload, time.Now()) {
				p.GoodbyeAndClose(p2ppb.DisconnectReason_BAD_MESSAGE)
				return
			}
		}
		switch code {
		case MsgLibp2pKeepAlivePing:
			now := time.Now()
			if dt := now.Sub(lastPingRefill).Seconds(); dt > 0 {
				pingTokens += dt * inboundKeepAlivePingRate
				if pingTokens > inboundKeepAlivePingRate {
					pingTokens = inboundKeepAlivePingRate
				}
				lastPingRefill = now
			}
			if pingTokens < 1.0 {
				p.GoodbyeAndClose(p2ppb.DisconnectReason_BAD_PROTOCOL)
				return
			}
			pingTokens -= 1.0
			p.lastSeenNanos.Store(now.UnixNano())
			pong, _ := EncodeKeepAlive(BuildKeepAlive())
			p.sendControl(MsgLibp2pKeepAlivePong, pong)
		case MsgLibp2pKeepAlivePong:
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
			// Matches libp2p 2.3.0 NodeDetectService: unexpected STATUS on an
			// established peer closes the connection.
			p.RecordDisconnectCause("unexpected post-handshake status")
			return
		case MsgLibp2pHello:
			// Matches libp2p 2.3.0 HandshakeService: a duplicate HELLO after
			// handshake disconnects with DUP_HANDSHAKE.
			p.GoodbyeAndClose(p2ppb.DisconnectReason_DUP_HANDSHAKE)
			return
		default:
			if p.closed.Load() || p.goodbye.Load() {
				return
			}
			// ChannelManager treats negative Java bytes as transport frames.
			if code >= 0x80 {
				p.GoodbyeAndClose(p2ppb.DisconnectReason_NO_SUCH_MESSAGE)
				return
			}
			p.lastSeenNanos.Store(time.Now().UnixNano())
			p.handler.OnMessage(p, code, payload)
		}
		// Keep an existing reusable frameBuf intact even when an occasional
		// > maxReusableFrameBodyCapacity frame allocates its own body slice.
		if cap(body) <= maxReusableFrameBodyCapacity && cap(body) >= cap(frameBuf) {
			frameBuf = body[:0]
		}
	}
}

func (p *Peer) writeLoop() {
	defer p.doneLoop()
	defer func() {
		// Coordinate automatic socket closure with GoodbyeAndClose under
		// deadlineMu so writeLoop exit never closes p.conn underneath an active
		// DISCONNECT write (and never waits on goodbyeDone).
		p.closeForAutoCleanup(false)
		p.finishWriterCleanup()
	}()
	if p.conn == nil {
		p.RecordDisconnectCause("write: nil connection")
		return
	}
	var writeBuf []byte
	for {
		var msg msgFrame
		select {
		case msg = <-p.ctrlWriteCh:
		default:
			// Keep control frames highest priority, and select fairly between
			// writeCh (block/INV gossip) and pbftWriteCh so PBFT PREPARE frames
			// never strictly preempt freshly-queued maintenance blocks ahead of
			// java-tron peers.
			select {
			case msg = <-p.ctrlWriteCh:
			case msg = <-p.writeCh:
			case msg = <-p.pbftWriteCh:
			case <-p.quit:
				return
			}
		}
		releaseFrame := func() {
			if msg.queuedBytes > 0 {
				p.writeQueueBytes.Add(-msg.queuedBytes)
				if victim := p.budget.release(p, msg.queuedBytes); victim != nil {
					p.evictForWriteBudget(victim)
				}
			}
		}
		if p.compress.Load() {
			var wire []byte
			var err error
			var reusedWriteBuf bool
			if msg.prepared != nil {
				wire, err = msg.prepared.compressedWire()
			} else {
				wire, err = wrapPostHandshakeInto(writeBuf[:0], true, msg.code, msg.payload)
				reusedWriteBuf = true
			}
			if err != nil {
				releaseFrame()
				p.RecordDisconnectCause("wrap: " + err.Error())
				peerLog.Warn("Peer frame wrap failed",
					"peer", p.id, "msg", MsgName(msg.code), "err", err)
				return
			}
			p.writeMu.Lock()
			if hook := p.preDeadlineHook; hook != nil {
				hook()
			}
			p.deadlineMu.Lock()
			if p.goodbye.Load() || p.closed.Load() {
				p.deadlineMu.Unlock()
				p.writeMu.Unlock()
				releaseFrame()
				return
			}
			_ = p.conn.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
			p.deadlineMu.Unlock()
			writeErr := writeAll(p.conn, wire)
			p.writeMu.Unlock()
			wireLen := len(wire)
			if reusedWriteBuf && cap(wire) <= maxReusableFrameBodyCapacity && cap(wire) >= cap(writeBuf) {
				writeBuf = wire[:0]
			}
			releaseFrame()
			if writeErr != nil {
				p.RecordDisconnectCause("write: " + writeErr.Error())
				return
			}
			TCPTraffic.AddOut(wireLen)
		} else {
			code := msg.code
			payload := msg.payload
			if msg.prepared != nil {
				code = msg.prepared.code
				payload = msg.prepared.payload
			}
			p.writeMu.Lock()
			if hook := p.preDeadlineHook; hook != nil {
				hook()
			}
			p.deadlineMu.Lock()
			if p.goodbye.Load() || p.closed.Load() {
				p.deadlineMu.Unlock()
				p.writeMu.Unlock()
				releaseFrame()
				return
			}
			_ = p.conn.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
			p.deadlineMu.Unlock()
			writeErr := WriteMsg(p.conn, code, payload)
			p.writeMu.Unlock()
			releaseFrame()
			if writeErr != nil {
				p.RecordDisconnectCause("write: " + writeErr.Error())
				return
			}
			TCPTraffic.AddOut(varint32Size(uint32(1+len(payload))) + 1 + len(payload))
		}
		p.lastSendNanos.Store(time.Now().UnixNano())
	}
}

// keepaliveLoop checks idle state every 2s, sends KEEP_ALIVE_PING after
// pingIdleTimeout of silence, and closes with PING_TIMEOUT if no PONG arrives
// within pingResponseTimeout (matching libp2p KeepAliveService).
func (p *Peer) keepaliveLoop() {
	defer p.doneLoop()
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
			if now.Sub(lastSend) > idleTimeout {
				ka := BuildKeepAlive()
				if payload, err := EncodeKeepAlive(ka); err == nil {
					// Register waitForPong before sending so a fast PONG cannot race
					// ahead and be overwritten (libp2p 2.3.0 KeepAliveService fix).
					p.pingSentNanos.Store(now.UnixNano())
					p.waitForPong.Store(true)
					if !p.sendControl(MsgLibp2pKeepAlivePing, payload) {
						p.waitForPong.Store(false)
					}
				}
			}
		case <-p.quit:
			return
		}
	}
}

func (p *Peer) disconnect() {
	// Atomically coordinate closure ownership with GoodbyeAndClose under
	// deadlineMu; if GoodbyeAndClose owns shutdown, wait for it to finish
	// writing DISCONNECT and closing p.conn before invoking OnPeerDisconnected.
	p.closeForAutoCleanup(true)
	if p.handler != nil {
		p.handler.OnPeerDisconnected(p)
	}
}
