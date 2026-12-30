package p2p

import (
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

type testHandler struct {
	mu       sync.Mutex
	messages []struct {
		code    byte
		payload []byte
	}
	connected    []*Peer
	disconnected []*Peer
}

func (h *testHandler) OnPeerConnected(p *Peer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.connected = append(h.connected, p)
}

func (h *testHandler) OnPeerDisconnected(p *Peer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.disconnected = append(h.disconnected, p)
}

func (h *testHandler) OnMessage(p *Peer, code byte, payload []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, struct {
		code    byte
		payload []byte
	}{code, payload})
}

func TestPeerSendReceive(t *testing.T) {
	c1, c2 := net.Pipe()
	h1 := &testHandler{}
	h2 := &testHandler{}

	p1 := NewPeer(c1, "pipe:1", false, h1)
	p2 := NewPeer(c2, "pipe:2", true, h2)

	p1.Start()
	p2.Start()

	// p1 sends a message, p2 receives it
	p1.Send(MsgPing, nil)
	time.Sleep(50 * time.Millisecond)

	h2.mu.Lock()
	if len(h2.messages) != 1 || h2.messages[0].code != MsgPing {
		t.Fatalf("expected 1 PING message, got %d", len(h2.messages))
	}
	h2.mu.Unlock()

	p1.Stop()
	p2.Stop()
}

func TestPeerDisconnectNotifiesHandler(t *testing.T) {
	c1, c2 := net.Pipe()
	h := &testHandler{}
	p := NewPeer(c1, "pipe:1", false, h)
	p.Start()

	// Close the other end
	c2.Close()
	time.Sleep(50 * time.Millisecond)

	h.mu.Lock()
	if len(h.disconnected) != 1 {
		t.Fatalf("expected 1 disconnect, got %d", len(h.disconnected))
	}
	h.mu.Unlock()
}

func TestPeerGoodbyeAndCloseWritesDisconnectReason(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	p := NewPeer(c1, "pipe:goodbye", false, &testHandler{})
	done := make(chan struct{})
	go func() {
		p.GoodbyeAndClose(p2ppb.DisconnectReason_PEER_QUITING)
		close(done)
	}()

	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	body, err := ReadFrameBody(c2)
	if err != nil {
		t.Fatalf("read goodbye frame: %v", err)
	}
	code, payload, err := UnwrapPostHandshake(body)
	if err != nil {
		t.Fatalf("unwrap goodbye frame: %v", err)
	}
	if code != MsgLibp2pDisconnect {
		t.Fatalf("goodbye code = %#x, want %#x", code, MsgLibp2pDisconnect)
	}
	msg, err := ParseDisconnect(payload)
	if err != nil {
		t.Fatalf("parse goodbye: %v", err)
	}
	if msg.Reason != p2ppb.DisconnectReason_PEER_QUITING {
		t.Fatalf("goodbye reason = %v, want PEER_QUITING", msg.Reason)
	}
	if got := p.DisconnectCause(); got != "local shutdown: PEER_QUITING" {
		t.Fatalf("disconnect cause = %q, want %q", got, "local shutdown: PEER_QUITING")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("GoodbyeAndClose did not return")
	}
	p.Stop()
}

func TestPeerRefreshesLastSeenOnInboundFrame(t *testing.T) {
	c1, c2 := net.Pipe()
	h := &testHandler{}
	p := NewPeer(c1, "pipe:seen", false, h)
	p.lastSeenNanos.Store(time.Now().Add(-time.Hour).UnixNano())
	before := p.lastSeenNanos.Load()
	p.Start()
	defer p.Stop()
	defer c2.Close()

	kaPayload, err := EncodeKeepAlive(BuildKeepAlive())
	if err != nil {
		t.Fatalf("encode ping: %v", err)
	}
	body, err := WrapPostHandshake(MsgLibp2pKeepAlivePing, kaPayload)
	if err != nil {
		t.Fatalf("wrap ping: %v", err)
	}
	if err := WriteFrameBody(c2, body); err != nil {
		t.Fatalf("write ping: %v", err)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := p.lastSeenNanos.Load(); got > before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("lastSeenNanos was not refreshed by inbound keepalive ping")
}

func TestPeerDisconnectCauseKeepsFirstReason(t *testing.T) {
	p := NewPeer(nil, "diagnostic-peer", false, nil)
	p.RecordDisconnectCause("application disconnect: BAD_PROTOCOL")
	p.RecordDisconnectCause("read: EOF")
	if got := p.DisconnectCause(); got != "application disconnect: BAD_PROTOCOL" {
		t.Fatalf("disconnect cause = %q", got)
	}
}

func TestPeerWriteDropWarningsAreAggregated(t *testing.T) {
	var buf bytes.Buffer
	previous := gtronlog.Root()
	defer gtronlog.SetDefault(previous)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelWarn)))

	p := NewPeer(nil, "slow-peer", false, nil)
	now := time.Now()
	p.reportWriteDrop(MsgBlock, now)
	p.reportWriteDrop(MsgBlock, now.Add(time.Second))
	p.reportWriteDrop(MsgTrxs, now.Add(peerWriteDropSummaryInterval))

	out := buf.String()
	if got := strings.Count(out, `msg="Peer write queue drops"`); got != 2 {
		t.Fatalf("summary count = %d, want 2:\n%s", got, out)
	}
	for _, field := range []string{"droppedSinceLastReport=1", "droppedSinceLastReport=2", "sampleMsg=", "sampleCode="} {
		if !strings.Contains(out, field) {
			t.Errorf("missing aggregate field %q:\n%s", field, out)
		}
	}
}

func TestPeerWriteDropConcurrentAccounting(t *testing.T) {
	p := NewPeer(nil, "slow-peer", false, nil)
	p.lastWriteDropSummaryNanos.Store(time.Now().UnixNano())
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.reportWriteDrop(MsgBlock, time.Now())
		}()
	}
	wg.Wait()
	if got := p.writeDrops.Load(); got != 64 {
		t.Fatalf("pending write drops = %d, want 64", got)
	}
}

func TestPeerUncompressedModeRoundtrip(t *testing.T) {
	c1, c2 := net.Pipe()
	h1 := &testHandler{}
	h2 := &testHandler{}

	p1 := NewPeer(c1, "raw:1", false, h1)
	p2 := NewPeer(c2, "raw:2", true, h2)
	p1.SetCompress(false)
	p2.SetCompress(false)
	p1.Start()
	p2.Start()
	defer p1.Stop()
	defer p2.Stop()

	want := []byte("uncompressed-legacy-payload")
	p1.Send(MsgPing, want)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		h2.mu.Lock()
		n := len(h2.messages)
		h2.mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	h2.mu.Lock()
	defer h2.mu.Unlock()
	if len(h2.messages) != 1 || h2.messages[0].code != MsgPing || !bytes.Equal(h2.messages[0].payload, want) {
		t.Fatalf("unexpected raw message: %+v", h2.messages)
	}
}

func TestPeerIdleAwareKeepaliveAndPingTimeout(t *testing.T) {
	c1, c2 := net.Pipe()
	h := &testHandler{}
	p := NewPeer(c1, "pipe:ka", false, h)
	p.keepaliveTick = 15 * time.Millisecond
	p.pingIdleTimeout = 60 * time.Millisecond
	p.pingResponseTimeout = 60 * time.Millisecond
	p.Start()
	defer p.Stop()
	defer c2.Close()

	// Drain any ping sent once idle, without responding with PONG -> should trigger PING_TIMEOUT.
	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	code, _, err := readWrappedFrameForPeerTest(c2)
	if err != nil {
		t.Fatalf("expected KEEP_ALIVE_PING when idle: %v", err)
	}
	if code != MsgLibp2pKeepAlivePing {
		t.Fatalf("expected KEEP_ALIVE_PING (0xFF), got %#x", code)
	}

	// Next frame from peer should be DISCONNECT(PING_TIMEOUT) because we never sent PONG.
	code, payload, err := readWrappedFrameForPeerTest(c2)
	if err != nil {
		t.Fatalf("expected DISCONNECT after missing PONG: %v", err)
	}
	if code != MsgLibp2pDisconnect {
		t.Fatalf("expected DISCONNECT (0xFB), got %#x", code)
	}
	dm, err := ParseDisconnect(payload)
	if err != nil || dm.Reason != p2ppb.DisconnectReason_PING_TIMEOUT {
		t.Fatalf("expected PING_TIMEOUT disconnect, got dm=%+v err=%v", dm, err)
	}
}

func readWrappedFrameForPeerTest(r net.Conn) (byte, []byte, error) {
	body, err := ReadFrameBody(r)
	if err != nil {
		return 0, nil, err
	}
	return UnwrapPostHandshake(body)
}

func TestPeerGoodbyeAndCloseSerializedWithWrites(t *testing.T) {
	c1, c2 := net.Pipe()
	p := NewPeer(c1, "pipe:serialize", false, &testHandler{})
	p.Start()
	defer p.Stop()
	defer c2.Close()

	// Drain from c2 while concurrently sending frames and calling GoodbyeAndClose.
	var sawDisconnect bool
	var readErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
		for {
			code, payload, err := readWrappedFrameForPeerTest(c2)
			if err != nil {
				readErr = err
				return
			}
			if code == MsgLibp2pDisconnect {
				dm, err := ParseDisconnect(payload)
				if err != nil || dm.Reason != p2ppb.DisconnectReason_TOO_MANY_PEERS {
					t.Errorf("bad disconnect frame: dm=%+v err=%v", dm, err)
				}
				sawDisconnect = true
				return
			}
			if code != MsgPing {
				t.Errorf("unexpected frame code %#x", code)
				return
			}
		}
	}()

	var sendWG sync.WaitGroup
	for range 4 {
		sendWG.Add(1)
		go func() {
			defer sendWG.Done()
			for range 20 {
				p.Send(MsgPing, []byte{0x01, 0x02, 0x03})
				time.Sleep(time.Millisecond)
			}
		}()
	}
	time.Sleep(10 * time.Millisecond)
	p.GoodbyeAndClose(p2ppb.DisconnectReason_TOO_MANY_PEERS)
	sendWG.Wait()

	<-done
	if !sawDisconnect {
		t.Fatalf("expected clean MsgLibp2pDisconnect without frame corruption, readErr=%v", readErr)
	}
}

func TestPeerAvgLatencyTracking(t *testing.T) {
	c1, c2 := net.Pipe()
	p := NewPeer(c1, "pipe:rtt", false, &testHandler{})
	p.Start()
	defer p.Stop()
	defer c2.Close()

	// 1) Unsolicited PONG must not alter avgLatencyMs or latencyCount.
	ka, _ := EncodeKeepAlive(BuildKeepAlive())
	unsolicited, err := WrapPostHandshake(MsgLibp2pKeepAlivePong, ka)
	if err != nil {
		t.Fatalf("wrap pong: %v", err)
	}
	if err := WriteFrameBody(c2, unsolicited); err != nil {
		t.Fatalf("write unsolicited pong: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	p.latencyMu.Lock()
	unsolicitedCount := p.latencyCount
	p.latencyMu.Unlock()
	if unsolicitedCount != 0 {
		t.Fatalf("unsolicited PONG modified latencyCount=%d, want 0", unsolicitedCount)
	}

	// 2) Solicited PONG updates cumulative moving average.
	p.pingSentNanos.Store(time.Now().Add(-30 * time.Millisecond).UnixNano())
	p.waitForPong.Store(true)
	solicited, err := WrapPostHandshake(MsgLibp2pKeepAlivePong, ka)
	if err != nil {
		t.Fatalf("wrap solicited pong: %v", err)
	}
	if err := WriteFrameBody(c2, solicited); err != nil {
		t.Fatalf("write solicited pong: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		p.latencyMu.Lock()
		cnt := p.latencyCount
		p.latencyMu.Unlock()
		if cnt == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := p.AvgLatencyMs(); got < 20 {
		t.Fatalf("AvgLatencyMs = %d ms, want >= 20 ms", got)
	}

	p.UpdateLatency(60 * time.Millisecond)
	// Cumulative moving average of (~30..50ms + 60ms) / 2 should be >= 40ms.
	if got := p.AvgLatencyMs(); got < 40 {
		t.Fatalf("second AvgLatencyMs = %d ms, want >= 40 ms", got)
	}
}

func TestPeerReadTimeoutClosesIdleConn(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	h := &testHandler{}
	p := NewPeer(c1, "pipe:readtimeout", false, h)
	p.pingIdleTimeout = 10 * time.Second
	p.pingResponseTimeout = 10 * time.Second
	p.keepaliveTick = 5 * time.Second
	p.SetReadTimeout(80 * time.Millisecond)
	p.Start()
	defer p.Stop()

	deadline := time.Now().Add(500 * time.Millisecond)
	var disconnected bool
	for time.Now().Before(deadline) {
		h.mu.Lock()
		disconnected = len(h.disconnected) > 0
		h.mu.Unlock()
		if disconnected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !disconnected {
		t.Fatal("expected idle peer to disconnect on read timeout within 500ms")
	}
	if cause := p.DisconnectCause(); !strings.Contains(cause, "read:") {
		t.Fatalf("DisconnectCause = %q, want read timeout prefix", cause)
	}
}

func TestPeerOversizedKeepAliveDisconnects(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	h := &testHandler{}
	p := NewPeer(c1, "198.51.100.31:18888", true, h)
	p.Start()
	defer p.Stop()

	// Send a compressed post-handshake KEEP_ALIVE_PING (>256 bytes); peer must drop immediately.
	body, err := WrapPostHandshake(MsgLibp2pKeepAlivePing, make([]byte, 300))
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrameBody(c2, body); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !p.closed.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	if !p.closed.Load() {
		t.Fatal("expected peer to close on oversized KEEP_ALIVE_PING")
	}
}

type failWriteConn struct {
	net.Conn
}

func (f *failWriteConn) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestPeerWriteLoopErrorClosesPeer(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	h := &testHandler{}
	p := NewPeer(&failWriteConn{Conn: c1}, "198.51.100.32:18888", false, h)
	p.Start()
	defer p.Stop()

	p.Send(0x01, []byte("hello"))

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !p.closed.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	if !p.closed.Load() {
		t.Fatal("expected writeLoop failure to close Peer")
	}
	if cause := p.DisconnectCause(); !strings.Contains(cause, "write:") {
		t.Fatalf("DisconnectCause = %q, want write prefix", cause)
	}
}

func TestPeerUpdateLatencySlidingWindowAndClearReadTimeout(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	h := &testHandler{}
	p := NewPeer(c1, "198.51.100.33:18888", true, h)
	for i := 0; i < 120; i++ {
		p.UpdateLatency(10 * time.Millisecond)
	}
	if got := p.AvgLatencyMs(); got != 10 {
		t.Fatalf("AvgLatencyMs after 120x10ms = %d, want 10", got)
	}
	// After 100+ samples, latency must remain responsive via updated totalLatencyMs.
	for i := 0; i < 20; i++ {
		p.UpdateLatency(100 * time.Millisecond)
	}
	if got := p.AvgLatencyMs(); got <= 15 {
		t.Fatalf("AvgLatencyMs froze at %d after 100 samples; expected update >15ms", got)
	}

	// Arm a short read timeout, start, let readLoop arm the deadline, then clear via SetReadTimeout(0) + PING.
	p.pingIdleTimeout = 10 * time.Second
	p.pingResponseTimeout = 10 * time.Second
	p.keepaliveTick = 5 * time.Second
	p.SetReadTimeout(60 * time.Millisecond)
	p.Start()
	defer p.Stop()

	time.Sleep(15 * time.Millisecond)
	p.SetReadTimeout(0)

	kaPayload, err := EncodeKeepAlive(BuildKeepAlive())
	if err != nil {
		t.Fatal(err)
	}
	pingBody, err := WrapPostHandshake(MsgLibp2pKeepAlivePing, kaPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrameBody(c2, pingBody); err != nil {
		t.Fatal(err)
	}
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	respBody, err := ReadFrameBody(c2)
	if err != nil {
		t.Fatalf("expected PONG frame reply: %v", err)
	}
	code, _, err := UnwrapPostHandshake(respBody)
	if err != nil || code != MsgLibp2pKeepAlivePong {
		t.Fatalf("expected PONG reply (%#x), got code=%#x err=%v", MsgLibp2pKeepAlivePong, code, err)
	}
	// Send a PONG frame next so readLoop observes readTimeoutNanos == 0 and clears
	// its deadline without tripping the 1/s inbound KEEP_ALIVE_PING rate limit.
	pongBody, err := WrapPostHandshake(MsgLibp2pKeepAlivePong, kaPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrameBody(c2, pongBody); err != nil {
		t.Fatal(err)
	}

	time.Sleep(150 * time.Millisecond)
	if p.closed.Load() {
		t.Fatalf("expected peer to stay open after SetReadTimeout(0), cause=%q", p.DisconnectCause())
	}
}

// NET-14: TrySend reports acceptance/drop accurately on healthy, saturated,
// budget-exceeded, and closed peers.
func TestPeerTrySendReturnValues(t *testing.T) {
	var nilPeer *Peer
	if nilPeer.TrySend(MsgPing, nil) {
		t.Fatal("nil Peer.TrySend must return false")
	}

	c1, c2 := net.Pipe()
	defer c2.Close()
	p := NewPeer(c1, "pipe:trysend", false, &testHandler{})
	p.writeCh = make(chan msgFrame, 2) // small channel to test saturation deterministically
	// Do not start writeLoop so frames stay queued in p.writeCh.
	if !p.TrySend(MsgInventory, []byte{1, 2, 3}) {
		t.Fatal("first TrySend should succeed")
	}
	if !p.TrySend(MsgInventory, []byte{4, 5, 6}) {
		t.Fatal("second TrySend should succeed")
	}
	if p.TrySend(MsgInventory, []byte{7, 8, 9}) {
		t.Fatal("third TrySend on saturated queue must return false")
	}
	// Priority control lane uses ctrlWriteCh independently and should still accept.
	if !p.TrySend(MsgLibp2pKeepAlivePing, nil) {
		t.Fatal("priority control TrySend should succeed even when data queue is full")
	}
	// Budget-exceeded rejection must return false.
	p.budget = newWriteBudget(10, 0)
	if p.TrySend(MsgPbftMsg, make([]byte, 32)) {
		t.Fatal("TrySend exceeding writeBudget must return false")
	}
	// Closed peer must return false.
	p.Close()
	if p.TrySend(MsgPing, nil) {
		t.Fatal("closed Peer.TrySend must return false")
	}
}

// stallingWriteConn blocks Write until the configured write deadline expires
// (or Close is called), allowing deterministic testing of GoodbyeAndClose's
// 250ms deadline vs writeLoop's 10s defaultWriteTimeout.
type stallingWriteConn struct {
	net.Conn
	mu                sync.Mutex
	writeEntered      chan struct{}
	enterOnce         sync.Once
	deadline          time.Time
	deadlineCh        chan struct{}
	closed            chan struct{}
	closeOnce         sync.Once
	sawShortDeadline  bool
	longAfterShortErr bool
}

func newStallingWriteConn(inner net.Conn) *stallingWriteConn {
	return &stallingWriteConn{
		Conn:         inner,
		writeEntered: make(chan struct{}),
		deadlineCh:   make(chan struct{}, 8),
		closed:       make(chan struct{}),
	}
}

func (s *stallingWriteConn) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	s.deadline = t
	if !t.IsZero() {
		rem := time.Until(t)
		if rem <= 500*time.Millisecond {
			s.sawShortDeadline = true
		} else if s.sawShortDeadline && rem > time.Second {
			s.longAfterShortErr = true
		}
	}
	s.mu.Unlock()
	select {
	case s.deadlineCh <- struct{}{}:
	default:
	}
	return nil
}

func (s *stallingWriteConn) Write(b []byte) (int, error) {
	s.enterOnce.Do(func() { close(s.writeEntered) })
	for {
		s.mu.Lock()
		dl := s.deadline
		s.mu.Unlock()
		if !dl.IsZero() {
			wait := time.Until(dl)
			if wait <= 0 {
				return 0, errors.New("i/o timeout")
			}
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
				return 0, errors.New("i/o timeout")
			case <-s.deadlineCh:
				timer.Stop()
			case <-s.closed:
				timer.Stop()
				return 0, net.ErrClosed
			}
		} else {
			select {
			case <-s.deadlineCh:
			case <-s.closed:
				return 0, net.ErrClosed
			}
		}
	}
}

func (s *stallingWriteConn) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return s.Conn.Close()
}

// NET-37: GoodbyeAndClose against a stalled writeLoop socket must return within
// ~250ms (never stretched to defaultWriteTimeout 10s), and nil-conn peers must
// not panic in readLoop/writeLoop/GoodbyeAndClose.
func TestPeerGoodbyeAndCloseStalledSocketAndNilConnGuards(t *testing.T) {
	// 1. Stalled writeLoop socket: GoodbyeAndClose must complete well under 1s (~250ms).
	c1, c2 := net.Pipe()
	defer c2.Close()
	stall := newStallingWriteConn(c1)
	p := NewPeer(stall, "stall:1", false, &testHandler{})
	p.Start()

	// Queue multiple frames so writeLoop immediately tries to proceed to a next
	// write as soon as the first write wakes on GoodbyeAndClose's 250ms deadline.
	for i := 0; i < 8; i++ {
		p.Send(MsgBlock, []byte("stalled-payload"))
	}
	select {
	case <-stall.writeEntered:
	case <-time.After(time.Second):
		t.Fatal("writeLoop never entered Write")
	}

	start := time.Now()
	p.GoodbyeAndClose(p2ppb.DisconnectReason_PEER_QUITING)
	elapsed := time.Since(start)
	p.Stop()

	if elapsed > 800*time.Millisecond {
		t.Fatalf("GoodbyeAndClose took %v on stalled socket; deadline was overwritten past 250ms", elapsed)
	}
	stall.mu.Lock()
	sawShort := stall.sawShortDeadline
	longAfterShort := stall.longAfterShortErr
	stall.mu.Unlock()
	if !sawShort {
		t.Fatal("expected GoodbyeAndClose to apply short 250ms write deadline")
	}
	if longAfterShort {
		t.Fatal("writeLoop overwrote GoodbyeAndClose's 250ms deadline with defaultWriteTimeout (10s)")
	}

	// 2. Nil-conn Peer must not panic in Start/Stop or GoodbyeAndClose.
	h := &testHandler{}
	nilConnPeer := NewPeer(nil, "nilconn:1", false, h)
	nilConnPeer.Start()
	nilConnPeer.Stop()
	nilConnPeer.GoodbyeAndClose(p2ppb.DisconnectReason_PEER_QUITING)
}

// NET-33: PreparedMsg fanout across compressed and uncompressed peers,
// preserving independent per-peer queues/budgets, wire byte parity, and
// single-execution wrapping under -race.
func TestPeerPreparedMsgFanoutAndIndependence(t *testing.T) {
	payload := bytes.Repeat([]byte("tron-block-payload-"), 4096) // ~76 KiB compressible
	pm := NewPreparedMsg(MsgBlock, payload)
	if pm.Code() != MsgBlock || !bytes.Equal(pm.Payload(), payload) {
		t.Fatal("PreparedMsg accessors mismatch")
	}

	// Nil safety.
	var nilPeer *Peer
	if nilPeer.TrySendPrepared(pm) {
		t.Fatal("nil Peer.TrySendPrepared must return false")
	}

	// Fan out concurrently to 4 compressed peers and 2 uncompressed peers.
	const numComp = 4
	const numPlain = 2
	total := numComp + numPlain
	senders := make([]*Peer, total)
	receivers := make([]*Peer, total)
	handlers := make([]*testHandler, total)

	for i := 0; i < total; i++ {
		c1, c2 := net.Pipe()
		h := &testHandler{}
		s := NewPeer(c1, "tx", false, &testHandler{})
		r := NewPeer(c2, "rx", true, h)
		comp := i < numComp
		s.SetCompress(comp)
		r.SetCompress(comp)
		s.Start()
		r.Start()
		senders[i] = s
		receivers[i] = r
		handlers[i] = h
	}
	defer func() {
		for i := 0; i < total; i++ {
			senders[i].Stop()
			receivers[i].Stop()
		}
	}()

	// Verify Saturated peer fails independently without blocking healthy peers.
	satC1, satC2 := net.Pipe()
	defer satC2.Close()
	satPeer := NewPeer(satC1, "sat", false, &testHandler{})
	satPeer.writeCh = make(chan msgFrame, 1)
	if !satPeer.TrySendPrepared(pm) {
		t.Fatal("first TrySendPrepared on satPeer should succeed")
	}
	if satPeer.TrySendPrepared(pm) {
		t.Fatal("second TrySendPrepared on saturated satPeer must return false")
	}
	satPeer.Close()

	// Send PreparedMsg concurrently to all healthy peers.
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(p *Peer) {
			defer wg.Done()
			if !p.TrySendPrepared(pm) {
				t.Errorf("TrySendPrepared failed on healthy peer %s", p.ID())
			}
		}(senders[i])
	}
	wg.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for i := 0; i < total; i++ {
		for time.Now().Before(deadline) {
			handlers[i].mu.Lock()
			n := len(handlers[i].messages)
			handlers[i].mu.Unlock()
			if n >= 1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		handlers[i].mu.Lock()
		msgCount := len(handlers[i].messages)
		var gotCode byte
		var gotPayload []byte
		if msgCount > 0 {
			gotCode = handlers[i].messages[0].code
			gotPayload = handlers[i].messages[0].payload
		}
		handlers[i].mu.Unlock()
		if msgCount != 1 || gotCode != MsgBlock || !bytes.Equal(gotPayload, payload) {
			t.Fatalf("peer %d received unexpected message: count=%d code=%#x", i, msgCount, gotCode)
		}
	}

	// Verify PreparedMsg cached wire bytes match WrapPostHandshake + varint32 byte-for-byte.
	wire, err := pm.compressedWire()
	if err != nil {
		t.Fatal(err)
	}
	wantBody, err := WrapPostHandshake(MsgBlock, payload)
	if err != nil {
		t.Fatal(err)
	}
	var wantFramed bytes.Buffer
	if err := WriteFrameBody(&wantFramed, wantBody); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(wire, wantFramed.Bytes()) {
		t.Fatal("PreparedMsg.compressedWire bytes differ from WriteFrameBody(WrapPostHandshake)")
	}
}

type countingReadConn struct {
	net.Conn
	reads sync.Mutex
	count int
}

func (c *countingReadConn) Read(p []byte) (int, error) {
	c.reads.Lock()
	c.count++
	c.reads.Unlock()
	return c.Conn.Read(p)
}

// NET-33: Verify Peer.readLoop buffers reads via bufio.Reader (avoiding 1-byte
// varint Read syscalls) and handles alternating small/large frames cleanly.
func TestPeerBufferedReadLoopFewerReadsAndAlternatingFrames(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	cr := &countingReadConn{Conn: c1}
	h := &testHandler{}
	p := NewPeer(cr, "buf:1", true, h)
	p.Start()
	defer p.Stop()

	// Write 10 small frames coalesced into a single wire chunk so bufio.Reader
	// reads all 10 frames (including their varint headers) in minimal Read calls.
	var batch bytes.Buffer
	for i := 0; i < 10; i++ {
		body, err := WrapPostHandshake(MsgInventory, []byte{byte(i), 1, 2, 3, 4})
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteFrameBody(&batch, body); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c2.Write(batch.Bytes()); err != nil {
		t.Fatal(err)
	}

	// Also send one large >256 KiB incompressible frame followed by another small frame
	// to verify alternating small/large frames decode cleanly with owned payloads.
	largePayload := makePseudoRandomPayload(300 << 10)
	largeBody, err := WrapPostHandshake(MsgBlock, largePayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrameBody(c2, largeBody); err != nil {
		t.Fatal(err)
	}
	tailPayload := []byte("after-large-frame")
	tailBody, err := WrapPostHandshake(MsgInventory, tailPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrameBody(c2, tailBody); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		n := len(h.messages)
		h.mu.Unlock()
		if n >= 12 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.messages) != 12 {
		t.Fatalf("received %d messages, want 12", len(h.messages))
	}
	if !bytes.Equal(h.messages[10].payload, largePayload) {
		t.Fatal("large frame payload mismatch")
	}
	if !bytes.Equal(h.messages[11].payload, tailPayload) {
		t.Fatal("tail small frame payload mismatch")
	}
	// Without bufio.Reader, 12 frames would require at least 26+ Read calls
	// (varint bytes + bodies). With bufio.Reader, the 10-frame batch reads in 1 call.
	cr.reads.Lock()
	readCalls := cr.count
	cr.reads.Unlock()
	if readCalls >= 12 {
		t.Fatalf("expected buffered readLoop to use far fewer Read calls than 12 frames, got %d", readCalls)
	}
}

type closeOnFirstMsgHandler struct {
	mu           sync.Mutex
	messages     []byte
	useGoodbye   bool
	closedSignal chan struct{}
	once         sync.Once
}

func (h *closeOnFirstMsgHandler) OnPeerConnected(*Peer)    {}
func (h *closeOnFirstMsgHandler) OnPeerDisconnected(*Peer) {}
func (h *closeOnFirstMsgHandler) OnMessage(p *Peer, code byte, _ []byte) {
	h.mu.Lock()
	h.messages = append(h.messages, code)
	h.mu.Unlock()
	h.once.Do(func() {
		if h.useGoodbye {
			p.GoodbyeAndClose(p2ppb.DisconnectReason_BAD_PROTOCOL)
		} else {
			p.Close()
		}
		close(h.closedSignal)
	})
}

// NET-33: When bufio.Reader holds multiple coalesced frames and the handler
// closes the peer on frame 1 (via Close or GoodbyeAndClose), frame 2 MUST NOT
// be dispatched after closure.
func TestPeerBufferedReadLoopStopsAfterHandlerClosesPeer(t *testing.T) {
	for _, useGoodbye := range []bool{false, true} {
		name := "Close"
		if useGoodbye {
			name = "GoodbyeAndClose"
		}
		t.Run(name, func(t *testing.T) {
			c1, c2 := net.Pipe()
			defer c2.Close()

			h := &closeOnFirstMsgHandler{
				useGoodbye:   useGoodbye,
				closedSignal: make(chan struct{}),
			}
			p := NewPeer(c1, "coalesced-close", true, h)
			p.Start()
			defer p.Stop()

			// Drain c2 asynchronously so GoodbyeAndClose's disconnect write doesn't block on net.Pipe.
			go func() {
				buf := make([]byte, 256)
				for {
					if _, err := c2.Read(buf); err != nil {
						return
					}
				}
			}()

			// Coalesce two valid frames into a single Write so bufio.Reader buffers both.
			var coalesced bytes.Buffer
			for _, code := range []byte{MsgDisconnect, MsgInventory} {
				body, err := WrapPostHandshake(code, []byte{0x01, 0x02})
				if err != nil {
					t.Fatal(err)
				}
				if err := WriteFrameBody(&coalesced, body); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := c2.Write(coalesced.Bytes()); err != nil {
				t.Fatal(err)
			}

			select {
			case <-h.closedSignal:
			case <-time.After(time.Second):
				t.Fatal("handler did not receive first frame")
			}
			p.Stop()

			h.mu.Lock()
			got := append([]byte(nil), h.messages...)
			h.mu.Unlock()
			if len(got) != 1 || got[0] != MsgDisconnect {
				t.Fatalf("dispatched frames = %#v, want only first frame [%#x]", got, MsgDisconnect)
			}
		})
	}
}

// NET-14/37: Concurrent TrySend/TrySendPrepared racing with GoodbyeAndClose and
// writeLoop exit must never leak per-peer writeQueueBytes or global writeBudget.
func TestPeerWriteBudgetZeroLeakOnConcurrentGoodbye(t *testing.T) {
	sharedBudget := newWriteBudget(defaultMaxPeerWriteBytes, defaultMaxGlobalWriteBytes)
	pm := NewPreparedMsg(MsgBlock, bytes.Repeat([]byte{0x33}, 512))

	for round := 0; round < 32; round++ {
		c1, c2 := net.Pipe()
		// Drain c2 in background so writeLoop runs actively while GoodbyeAndClose races.
		go func() {
			buf := make([]byte, 4096)
			for {
				if _, err := c2.Read(buf); err != nil {
					return
				}
			}
		}()

		p := NewPeer(c1, "budget-race", false, &testHandler{})
		p.budget = sharedBudget
		p.Start()

		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 64 {
					p.TrySend(MsgInventory, []byte{1, 2, 3, 4, 5, 6, 7, 8})
					p.TrySendPrepared(pm)
				}
			}()
		}
		var goodbyeWG sync.WaitGroup
		goodbyeWG.Add(1)
		go func() {
			defer goodbyeWG.Done()
			p.GoodbyeAndClose(p2ppb.DisconnectReason_PEER_QUITING)
		}()
		wg.Wait()
		goodbyeWG.Wait()
		p.Stop()
		_ = c2.Close()

		if got := p.writeQueueBytes.Load(); got != 0 {
			t.Fatalf("round %d: writeQueueBytes = %d after Stop, want 0", round, got)
		}
		// Post-cleanup TrySend/TrySendPrepared must always return false and leave
		// writeQueueBytes == 0 even when writeCh has free capacity.
		if p.TrySend(MsgInventory, []byte{1, 2, 3}) || p.TrySendPrepared(pm) {
			t.Fatalf("round %d: TrySend succeeded after terminal writer cleanup", round)
		}
		if got := p.writeQueueBytes.Load(); got != 0 {
			t.Fatalf("round %d: post-cleanup TrySend mutated writeQueueBytes to %d", round, got)
		}
	}

	sharedBudget.mu.Lock()
	total := sharedBudget.total
	perPeerLen := len(sharedBudget.perPeer)
	closingLen := len(sharedBudget.closing)
	evicting := sharedBudget.evicting
	sharedBudget.mu.Unlock()

	if total != 0 || perPeerLen != 0 || closingLen != 0 || evicting != nil {
		t.Fatalf("writeBudget leaked after concurrent goodbye: total=%d perPeer=%d closing=%d evicting=%v",
			total, perPeerLen, closingLen, evicting)
	}
}

// NET-14/37: Deterministic admission barrier immediately after successful
// budget.reserve forces finishWriterCleanup to contend directly on sendMu
// against a paused enqueue (for both ordinary TrySend and TrySendPrepared).
func TestPeerEnqueueReservationBarrierAgainstWriterCleanup(t *testing.T) {
	payload := bytes.Repeat([]byte{0x44}, 512)
	pm := NewPreparedMsg(MsgBlock, payload)

	for _, tc := range []struct {
		name     string
		prepared bool
		wantSz   int64
	}{
		{name: "ordinary", prepared: false, wantSz: frameBudgetBytes(payload)},
		{name: "prepared", prepared: true, wantSz: pm.queuedBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sharedBudget := newWriteBudget(defaultMaxPeerWriteBytes, defaultMaxGlobalWriteBytes)
			c1, c2 := net.Pipe()
			defer c2.Close()

			reserved := make(chan struct{})
			releaseEnqueue := make(chan struct{})
			cleanupReached := make(chan struct{})
			var sendMuUnlockedInCleanup atomic.Bool
			var reserveOnce, releaseOnce, cleanupOnce sync.Once
			unblockEnqueue := func() {
				releaseOnce.Do(func() { close(releaseEnqueue) })
			}

			p := NewPeer(c1, "enqueue-barrier-"+tc.name, false, &testHandler{})
			p.budget = sharedBudget
			p.afterReserveHook = func() {
				reserveOnce.Do(func() {
					close(reserved)
					<-releaseEnqueue
				})
			}
			p.beforeWriterCleanupHook = func() {
				cleanupOnce.Do(func() {
					// Deterministic mutex-contention proof: enqueue must hold
					// p.sendMu at the exact moment finishWriterCleanup arrives
					// to perform its blocking p.sendMu.Lock().
					if p.sendMu.TryLock() {
						p.sendMu.Unlock()
						sendMuUnlockedInCleanup.Store(true)
					}
					close(cleanupReached)
				})
			}
			p.Start()
			// LIFO defer order: unblockEnqueue runs before p.Stop() so a fatal
			// assertion can never deadlock Stop().
			defer p.Stop()
			defer unblockEnqueue()

			sendRes := make(chan bool, 1)
			go func() {
				if tc.prepared {
					sendRes <- p.TrySendPrepared(pm)
				} else {
					sendRes <- p.TrySend(MsgInventory, payload)
				}
			}()

			select {
			case <-reserved:
			case <-time.After(time.Second):
				t.Fatal("enqueue never reached post-reservation barrier")
			}

			// Verify reservation is live while writeQueueBytes has not been updated yet.
			sharedBudget.mu.Lock()
			gotTotal := sharedBudget.total
			gotPeer := sharedBudget.perPeer[p]
			sharedBudget.mu.Unlock()
			if gotTotal != tc.wantSz || gotPeer != tc.wantSz {
				t.Fatalf("budget at reservation barrier: total=%d perPeer=%d, want %d", gotTotal, gotPeer, tc.wantSz)
			}
			if qb := p.writeQueueBytes.Load(); qb != 0 {
				t.Fatalf("writeQueueBytes = %d before publication, want 0", qb)
			}

			// Trigger writeLoop exit -> finishWriterCleanup must contend on sendMu.
			p.Close()
			select {
			case <-cleanupReached:
			case <-time.After(time.Second):
				t.Fatal("finishWriterCleanup never reached sendMu contention boundary")
			}
			if sendMuUnlockedInCleanup.Load() {
				t.Fatal("p.sendMu was unlocked when finishWriterCleanup arrived while enqueue was paused")
			}
			if p.writerExited.Load() {
				t.Fatal("finishWriterCleanup completed while enqueue still held post-reservation barrier")
			}

			unblockEnqueue()
			select {
			case ok := <-sendRes:
				if !ok {
					t.Fatal("paused enqueue failed to publish before terminal writer cleanup")
				}
			case <-time.After(time.Second):
				t.Fatal("paused enqueue did not return after release")
			}

			p.Stop()

			if !p.writerExited.Load() {
				t.Fatal("expected writerExited=true after Stop")
			}
			if qb := p.writeQueueBytes.Load(); qb != 0 {
				t.Fatalf("writeQueueBytes = %d after Stop, want 0", qb)
			}
			sharedBudget.mu.Lock()
			total := sharedBudget.total
			perPeerLen := len(sharedBudget.perPeer)
			closingLen := len(sharedBudget.closing)
			evicting := sharedBudget.evicting
			sharedBudget.mu.Unlock()
			if total != 0 || perPeerLen != 0 || closingLen != 0 || evicting != nil {
				t.Fatalf("writeBudget leaked after barrier contention: total=%d perPeer=%d closing=%d evicting=%v",
					total, perPeerLen, closingLen, evicting)
			}

			// Post-cleanup sends must be rejected cleanly with zero accounting mutation.
			if p.TrySend(MsgInventory, payload) || p.TrySendPrepared(pm) {
				t.Fatal("TrySend/TrySendPrepared succeeded after terminal writer cleanup")
			}
			if qb := p.writeQueueBytes.Load(); qb != 0 {
				t.Fatalf("post-cleanup TrySend mutated writeQueueBytes to %d", qb)
			}
			sharedBudget.mu.Lock()
			postTotal := sharedBudget.total
			sharedBudget.mu.Unlock()
			if postTotal != 0 {
				t.Fatalf("post-cleanup TrySend mutated writeBudget total to %d", postTotal)
			}
		})
	}
}

type goodbyeBarrierConn struct {
	net.Conn
	onReadEnter         func()
	onReadByte          func()
	onWriteEnter        func()
	releaseWrite        <-chan struct{}
	writeReleased       *atomic.Bool
	closedBeforeRelease *atomic.Bool
	injectReadErr       <-chan error
	writeOnce           sync.Once
}

func (c *goodbyeBarrierConn) Read(b []byte) (int, error) {
	if c.onReadEnter != nil {
		c.onReadEnter()
	}
	if c.injectReadErr != nil {
		err, ok := <-c.injectReadErr
		if !ok {
			return 0, io.EOF
		}
		return 0, err
	}
	n, err := c.Conn.Read(b)
	if n > 0 && c.onReadByte != nil {
		c.onReadByte()
	}
	return n, err
}

func (c *goodbyeBarrierConn) Write(b []byte) (int, error) {
	c.writeOnce.Do(func() {
		if c.onWriteEnter != nil {
			c.onWriteEnter()
		}
		if c.releaseWrite != nil {
			<-c.releaseWrite
		}
	})
	return c.Conn.Write(b)
}

func (c *goodbyeBarrierConn) Close() error {
	if c.writeReleased != nil && !c.writeReleased.Load() && c.closedBeforeRelease != nil {
		c.closedBeforeRelease.Store(true)
	}
	return c.Conn.Close()
}

type timeoutNetErr struct{}

func (timeoutNetErr) Error() string   { return "simulated read timeout" }
func (timeoutNetErr) Timeout() bool   { return true }
func (timeoutNetErr) Temporary() bool { return true }

type goodbyeOrderHandler struct {
	testHandler
	disconnectedCount        atomic.Int32
	goodbyeNotDoneOnCallback atomic.Bool
}

func (h *goodbyeOrderHandler) OnPeerDisconnected(p *Peer) {
	p.deadlineMu.Lock()
	done := p.goodbyeDone
	p.deadlineMu.Unlock()
	if done == nil {
		h.goodbyeNotDoneOnCallback.Store(true)
	} else {
		select {
		case <-done:
		default:
			h.goodbyeNotDoneOnCallback.Store(true)
		}
	}
	h.disconnectedCount.Add(1)
	h.testHandler.OnPeerDisconnected(p)
}

// NET-33/37 (P1/P2): Deterministic barrier tests proving readLoop cleanup
// (both on inbound traffic observing goodbye AND on independent read error
// while goodbye holds ownership) waits for GoodbyeAndClose to finish writing
// DISCONNECT instead of closing p.conn underneath it.
func TestPeerGoodbyeAndCloseDeliversDisconnectUnderInboundTraffic(t *testing.T) {
	newTCPPair := func(t *testing.T) (net.Conn, net.Conn) {
		t.Helper()
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		acceptCh := make(chan net.Conn, 1)
		acceptErr := make(chan error, 1)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				acceptErr <- err
				return
			}
			acceptCh <- c
		}()
		cRemote, err := net.Dial("tcp4", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		select {
		case cLocal := <-acceptCh:
			return cLocal, cRemote
		case err := <-acceptErr:
			_ = cRemote.Close()
			t.Fatal(err)
			return nil, nil
		}
	}

	t.Run("inbound_frame_reaches_readLoop_while_goodbye_write_held", func(t *testing.T) {
		cLocal, cRemote := newTCPPair(t)
		defer cRemote.Close()

		readEntered := make(chan struct{})
		inboundRead := make(chan struct{})
		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		disconnectWaiting := make(chan struct{})
		var readEnterOnce, readOnce, writeEnterOnce, releaseOnce, waitOnce sync.Once
		var writeReleased, closedBeforeRelease atomic.Bool

		unblockWrite := func() {
			releaseOnce.Do(func() {
				writeReleased.Store(true)
				close(releaseWrite)
			})
		}

		bc := &goodbyeBarrierConn{
			Conn: cLocal,
			onReadEnter: func() {
				readEnterOnce.Do(func() { close(readEntered) })
			},
			onReadByte: func() {
				readOnce.Do(func() { close(inboundRead) })
			},
			onWriteEnter: func() {
				writeEnterOnce.Do(func() { close(writeEntered) })
			},
			releaseWrite:        releaseWrite,
			writeReleased:       &writeReleased,
			closedBeforeRelease: &closedBeforeRelease,
		}

		h := &goodbyeOrderHandler{}
		p := NewPeer(bc, "duplex-goodbye-barrier", true, h)
		p.onGoodbyeWaitHook = func() {
			waitOnce.Do(func() { close(disconnectWaiting) })
		}
		p.Start()
		defer p.Stop()
		defer unblockWrite()

		// Ensure readLoop is actively parked in conn.Read BEFORE initiating goodbye.
		select {
		case <-readEntered:
		case <-time.After(time.Second):
			t.Fatal("readLoop never entered conn.Read")
		}

		// Start remote reader expecting the outbound DISCONNECT frame.
		gotDisconnect := make(chan p2ppb.DisconnectReason, 1)
		readErrCh := make(chan error, 1)
		remoteReaderDone := make(chan struct{})
		go func() {
			defer close(remoteReaderDone)
			_ = cRemote.SetReadDeadline(time.Now().Add(2 * time.Second))
			code, payload, err := readWrappedFrameForPeerTest(cRemote)
			if err != nil {
				readErrCh <- err
				return
			}
			if code != MsgLibp2pDisconnect {
				readErrCh <- errors.New("expected MsgLibp2pDisconnect")
				return
			}
			dm, err := ParseDisconnect(payload)
			if err != nil {
				readErrCh <- err
				return
			}
			gotDisconnect <- dm.Reason
		}()

		goodbyeDone := make(chan struct{})
		go func() {
			defer close(goodbyeDone)
			p.GoodbyeAndClose(p2ppb.DisconnectReason_RANDOM_ELIMINATION)
		}()

		// 1. Hold GoodbyeAndClose right inside conn.Write for DISCONNECT.
		select {
		case <-writeEntered:
		case <-time.After(time.Second):
			t.Fatal("GoodbyeAndClose never entered conn.Write")
		}

		// 2. Deliver an inbound frame from remote while goodbye write is held.
		body, err := WrapPostHandshake(MsgInventory, []byte{0x01, 0x02, 0x03, 0x04})
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteFrameBody(cRemote, body); err != nil {
			t.Fatalf("remote WriteFrameBody: %v", err)
		}

		// 3. Establish that readLoop read the inbound frame AND reader cleanup
		// reached the goodbye-wait boundary while goodbye write is still held.
		select {
		case <-inboundRead:
		case <-time.After(time.Second):
			t.Fatal("inbound frame never reached readLoop")
		}
		select {
		case <-disconnectWaiting:
		case <-time.After(time.Second):
			t.Fatal("readLoop disconnect never reached goodbye-wait boundary while write held")
		}

		// 4. Verify the connection remained open throughout the held goodbye interval.
		if closedBeforeRelease.Load() || p.IsClosed() {
			t.Fatal("reader cleanup closed p.conn while GoodbyeAndClose write was still outstanding")
		}

		// 5. Release the goodbye write and assert decoded DISCONNECT + clean join.
		unblockWrite()
		select {
		case <-goodbyeDone:
		case <-time.After(time.Second):
			t.Fatal("GoodbyeAndClose did not complete after releasing write")
		}
		select {
		case reason := <-gotDisconnect:
			if reason != p2ppb.DisconnectReason_RANDOM_ELIMINATION {
				t.Fatalf("disconnect reason = %v, want RANDOM_ELIMINATION", reason)
			}
		case err := <-readErrCh:
			t.Fatalf("remote got %v before outbound DISCONNECT", err)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for outbound DISCONNECT")
		}

		<-remoteReaderDone
		p.Stop()
		if got := h.disconnectedCount.Load(); got != 1 {
			t.Fatalf("OnPeerDisconnected count = %d, want 1", got)
		}
		if h.goodbyeNotDoneOnCallback.Load() {
			t.Fatal("OnPeerDisconnected ran before p.goodbyeDone closed")
		}
	})

	t.Run("read_error_during_held_goodbye_write_preserves_disconnect", func(t *testing.T) {
		cLocal, cRemote := newTCPPair(t)
		defer cRemote.Close()

		readEntered := make(chan struct{})
		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		disconnectWaiting := make(chan struct{})
		injectReadErr := make(chan error)
		var readEnterOnce, writeEnterOnce, releaseOnce, waitOnce, closeErrOnce sync.Once
		var writeReleased, closedBeforeRelease atomic.Bool

		unblockWrite := func() {
			releaseOnce.Do(func() {
				writeReleased.Store(true)
				close(releaseWrite)
			})
		}
		unblockRead := func() {
			closeErrOnce.Do(func() { close(injectReadErr) })
		}

		bc := &goodbyeBarrierConn{
			Conn: cLocal,
			onReadEnter: func() {
				readEnterOnce.Do(func() { close(readEntered) })
			},
			onWriteEnter: func() {
				writeEnterOnce.Do(func() { close(writeEntered) })
			},
			releaseWrite:        releaseWrite,
			writeReleased:       &writeReleased,
			closedBeforeRelease: &closedBeforeRelease,
			injectReadErr:       injectReadErr,
		}

		h := &goodbyeOrderHandler{}
		p := NewPeer(bc, "read-err-goodbye-barrier", true, h)
		p.onGoodbyeWaitHook = func() {
			waitOnce.Do(func() { close(disconnectWaiting) })
		}
		p.Start()
		defer p.Stop()
		defer unblockWrite()
		defer unblockRead()

		// Ensure readLoop is actively parked inside conn.Read BEFORE initiating goodbye.
		select {
		case <-readEntered:
		case <-time.After(time.Second):
			t.Fatal("readLoop never entered conn.Read")
		}

		gotDisconnect := make(chan p2ppb.DisconnectReason, 1)
		readErrCh := make(chan error, 1)
		remoteReaderDone := make(chan struct{})
		go func() {
			defer close(remoteReaderDone)
			_ = cRemote.SetReadDeadline(time.Now().Add(2 * time.Second))
			code, payload, err := readWrappedFrameForPeerTest(cRemote)
			if err != nil {
				readErrCh <- err
				return
			}
			if code != MsgLibp2pDisconnect {
				readErrCh <- errors.New("expected MsgLibp2pDisconnect")
				return
			}
			dm, err := ParseDisconnect(payload)
			if err != nil {
				readErrCh <- err
				return
			}
			gotDisconnect <- dm.Reason
		}()

		goodbyeDone := make(chan struct{})
		go func() {
			defer close(goodbyeDone)
			p.GoodbyeAndClose(p2ppb.DisconnectReason_RANDOM_ELIMINATION)
		}()

		select {
		case <-writeEntered:
		case <-time.After(time.Second):
			t.Fatal("GoodbyeAndClose never entered conn.Write")
		}

		// Force readLoop to exit on an independent read timeout while goodbye
		// owns the socket and is blocked writing DISCONNECT.
		select {
		case injectReadErr <- timeoutNetErr{}:
		case <-time.After(time.Second):
			t.Fatal("readLoop did not consume injected read timeout")
		}

		select {
		case <-disconnectWaiting:
		case <-time.After(time.Second):
			t.Fatal("readLoop error cleanup never reached goodbye-wait boundary")
		}
		if closedBeforeRelease.Load() || p.IsClosed() {
			t.Fatal("read-error cleanup closed p.conn while GoodbyeAndClose write was outstanding")
		}

		unblockWrite()
		select {
		case <-goodbyeDone:
		case <-time.After(time.Second):
			t.Fatal("GoodbyeAndClose did not complete")
		}
		select {
		case reason := <-gotDisconnect:
			if reason != p2ppb.DisconnectReason_RANDOM_ELIMINATION {
				t.Fatalf("disconnect reason = %v, want RANDOM_ELIMINATION", reason)
			}
		case err := <-readErrCh:
			t.Fatalf("remote got %v before outbound DISCONNECT", err)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for outbound DISCONNECT")
		}
		<-remoteReaderDone
		p.Stop()
		if got := h.disconnectedCount.Load(); got != 1 {
			t.Fatalf("OnPeerDisconnected count = %d, want 1", got)
		}
		if h.goodbyeNotDoneOnCallback.Load() {
			t.Fatal("OnPeerDisconnected ran before p.goodbyeDone closed")
		}
	})
}

// NET-37 deterministic pre-deadline barrier: pause writeLoop while it ALREADY
// holds writeMu just before acquiring deadlineMu to set defaultWriteTimeout (10s),
// invoke GoodbyeAndClose (which sets goodbye=true + 250ms deadline under deadlineMu),
// then release writeLoop and assert it never overwrites the 250ms deadline to 10s
// and GoodbyeAndClose delivers DISCONNECT cleanly.
func TestPeerGoodbyeAndClosePreDeadlineBarrier(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	shortSeen := make(chan struct{})
	var shortOnce sync.Once
	var mu sync.Mutex
	var sawLongAfterShort bool

	recConn := &deadlineRecordingConn{
		Conn: c1,
		onDeadline: func(dl time.Time) {
			if dl.IsZero() {
				return
			}
			rem := time.Until(dl)
			mu.Lock()
			if rem <= 500*time.Millisecond {
				shortOnce.Do(func() { close(shortSeen) })
			} else {
				select {
				case <-shortSeen:
					sawLongAfterShort = true
				default:
				}
			}
			mu.Unlock()
		},
	}

	inWriteMu := make(chan struct{})
	releaseWriteLoop := make(chan struct{})
	var hookOnce, releaseOnce sync.Once
	unblockWriteLoop := func() {
		releaseOnce.Do(func() { close(releaseWriteLoop) })
	}

	p := NewPeer(recConn, "pre-deadline-barrier", false, &testHandler{})
	p.preDeadlineHook = func() {
		hookOnce.Do(func() {
			close(inWriteMu)
			<-releaseWriteLoop
		})
	}
	p.Start()
	// LIFO defer order: unblockWriteLoop executes BEFORE p.Stop() so a fatal
	// timeout on shortSeen can never deadlock p.Stop().
	defer p.Stop()
	defer unblockWriteLoop()

	p.Send(MsgBlock, []byte("queued-before-goodbye"))
	select {
	case <-inWriteMu:
	case <-time.After(time.Second):
		t.Fatal("writeLoop never reached preDeadlineHook under writeMu")
	}

	// Start reading from c2 so GoodbyeAndClose's DISCONNECT write succeeds once writeMu releases.
	gotDisc := make(chan error, 1)
	go func() {
		_ = c2.SetReadDeadline(time.Now().Add(time.Second))
		code, payload, err := readWrappedFrameForPeerTest(c2)
		if err != nil {
			gotDisc <- err
			return
		}
		if code != MsgLibp2pDisconnect {
			gotDisc <- errors.New("expected DISCONNECT, got another frame")
			return
		}
		dm, err := ParseDisconnect(payload)
		if err != nil || dm.Reason != p2ppb.DisconnectReason_PEER_QUITING {
			gotDisc <- errors.New("unexpected DISCONNECT payload")
			return
		}
		gotDisc <- nil
	}()

	goodbyeDone := make(chan struct{})
	go func() {
		p.GoodbyeAndClose(p2ppb.DisconnectReason_PEER_QUITING)
		close(goodbyeDone)
	}()

	// Wait until GoodbyeAndClose has applied its 250ms deadline while writeLoop
	// is still paused inside writeMu before deadlineMu.
	select {
	case <-shortSeen:
	case <-time.After(time.Second):
		t.Fatal("GoodbyeAndClose never set its 250ms deadline")
	}

	// Release writeLoop: it must see p.goodbye under deadlineMu and exit without
	// setting defaultWriteTimeout (10s) or writing the queued MsgBlock.
	unblockWriteLoop()

	select {
	case <-goodbyeDone:
	case <-time.After(time.Second):
		t.Fatal("GoodbyeAndClose did not complete")
	}
	if err := <-gotDisc; err != nil {
		t.Fatalf("remote DISCONNECT verification failed: %v", err)
	}
	mu.Lock()
	overwrote := sawLongAfterShort
	mu.Unlock()
	if overwrote {
		t.Fatal("writeLoop overwrote GoodbyeAndClose's 250ms deadline with 10s defaultWriteTimeout")
	}
}

type deadlineRecordingConn struct {
	net.Conn
	onDeadline func(time.Time)
}

func (d *deadlineRecordingConn) SetWriteDeadline(t time.Time) error {
	if d.onDeadline != nil {
		d.onDeadline(t)
	}
	return d.Conn.SetWriteDeadline(t)
}

// NET-14 (Item #6): Draining an earlier in-flight write via writeBudget.release
// to cur == 0 BEFORE Close()/releasePeer executes must NOT clear b.closing[p]
// or reopen a peer already selected for eviction.
func TestWriteBudgetReleasePreservesClosingStateOnEvictedPeer(t *testing.T) {
	b := newWriteBudget(2000, 1500)
	pa := NewPeer(nil, "a", false, nil)
	pb := NewPeer(nil, "b", false, nil)
	pa.budget = b
	pb.budget = b

	// Reserve 400B for pa and 400B for pb (an earlier queued write).
	if ok, victim := b.reserve(pa, 400); !ok || victim != nil {
		t.Fatalf("reserve pa = (%v, %v), want (true, nil)", ok, victim)
	}
	if ok, victim := b.reserve(pb, 400); !ok || victim != nil {
		t.Fatalf("reserve pb = (%v, %v), want (true, nil)", ok, victim)
	}

	// Second write on pb pushes total to 1600 >= 1500 -> global self-eviction of pb.
	if ok, victim := b.reserve(pb, 800); ok || victim != pb {
		t.Fatalf("self-eviction reserve pb = (%v, %v), want (false, pb)", ok, victim)
	}

	// Before asynchronous pb.Close()/releasePeer runs, pb's earlier 400B write drains to cur == 0.
	_ = b.release(pb, 400)

	// pb MUST remain marked closing and reject new reservations until terminal releasePeer(pb).
	if ok, victim := b.reserve(pb, 100); ok || victim != nil {
		t.Fatalf("reopened condemned pb after drain: reserve = (%v, %v), want (false, nil)", ok, victim)
	}
	b.mu.Lock()
	stillClosing := b.closing[pb]
	b.mu.Unlock()
	if !stillClosing {
		t.Fatal("expected b.closing[pb] to remain true after release to cur==0")
	}

	// Terminal releasePeer clears closing cleanly and leaves only pa's 400B.
	_ = b.releasePeer(pb)
	b.mu.Lock()
	closingAfter := b.closing[pb]
	totalAfter := b.total
	b.mu.Unlock()
	if closingAfter || totalAfter != 400 {
		t.Fatalf("after releasePeer(pb): closing=%v total=%d, want false/400", closingAfter, totalAfter)
	}
}

func TestPeerStartAfterCloseAndConcurrentStart(t *testing.T) {
	for i := 0; i < 32; i++ {
		a, b := net.Pipe()
		p := NewPeer(a, "pipe", false, &testHandler{})
		var cleanups atomic.Int32
		p.beforeWriterCleanupHook = func() { cleanups.Add(1) }
		if i == 0 {
			p.Close()
			p.Start()
			if p.started.Load() {
				t.Fatal("closed peer started")
			}
		} else {
			var wg sync.WaitGroup
			wg.Go(p.Start)
			wg.Go(p.Start)
			wg.Go(p.Close)
			wg.Wait()
		}
		p.Stop()
		b.Close()
		if cleanups.Load() != 1 {
			t.Fatalf("writer cleanup count = %d", cleanups.Load())
		}
	}
}

func assertControlDisconnect(t *testing.T, opcode byte, data []byte, want p2ppb.DisconnectReason) {
	t.Helper()
	a, b := net.Pipe()
	defer b.Close()
	_ = b.SetDeadline(time.Now().Add(2 * time.Second))
	h := &testHandler{}
	p := NewPeer(a, "pipe", true, h)
	p.Start()
	defer p.Stop()
	if err := writeWrappedFrame(b, opcode, data); err != nil {
		t.Fatal(err)
	}
	code, wire, err := readWrappedFrame(b)
	if err != nil || code != MsgLibp2pDisconnect {
		t.Fatalf("opcode %#x: %x %v", opcode, code, err)
	}
	dm, err := ParseDisconnect(wire)
	if err != nil || dm.Reason != want {
		t.Fatalf("opcode %#x: disconnect %v err=%v want=%v", opcode, dm, err, want)
	}
	p.Stop()
	if len(h.messages) != 0 {
		t.Fatalf("opcode %#x reached application", opcode)
	}
}

func TestPeerRejectsUnknownTransportOpcodes(t *testing.T) {
	for code := byte(0x80); code < MsgLibp2pDisconnect; code++ {
		assertControlDisconnect(t, code, []byte{1}, p2ppb.DisconnectReason_NO_SUCH_MESSAGE)
	}
}

func TestPeerKeepAliveWireValidation(t *testing.T) {
	now := time.Now()
	encode := func(ts int64) []byte {
		b, _ := EncodeKeepAlive(&p2ppb.KeepAliveMessage{Timestamp: ts})
		return b
	}
	bound := now.Add(NetworkTimeDiff).UnixMilli()
	if !validKeepAlive(encode(bound), now) || validKeepAlive(encode(bound+1), now) || !validKeepAlive(encode(1), now) {
		t.Fatal("Java timestamp boundary")
	}
	for _, code := range []byte{MsgLibp2pKeepAlivePing, MsgLibp2pKeepAlivePong} {
		for _, bad := range [][]byte{nil, {0xff}, encode(-1), encode(now.Add(time.Hour).UnixMilli()), make([]byte, maxKeepAlivePayloadSize+1)} {
			assertControlDisconnect(t, code, bad, p2ppb.DisconnectReason_BAD_MESSAGE)
		}
	}
	a, b := net.Pipe()
	defer b.Close()
	_ = b.SetDeadline(time.Now().Add(time.Second))
	p := NewPeer(a, "pipe", true, &testHandler{})
	p.Start()
	defer p.Stop()
	if err := writeWrappedFrame(b, 0xff, encode(1)); err != nil {
		t.Fatal(err)
	}
	code, payload, err := readWrappedFrame(b)
	if err != nil || code != 0xfe {
		t.Fatalf("transport PONG: %x %v", code, err)
	}
	ka, err := ParseKeepAlive(payload)
	if err != nil || ka.Timestamp < now.UnixMilli() || ka.Timestamp > time.Now().UnixMilli() {
		t.Fatalf("PONG timestamp: %v %v", ka, err)
	}
}

func TestPeerKeepAliveSendIdleOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPeer(nil, "pipe", false, &testHandler{})
		p.lastSeenNanos.Store(time.Now().Add(-time.Hour).UnixNano())
		p.wg.Add(1)
		go p.keepaliveLoop()
		defer p.Stop()
		time.Sleep(KeepAliveTimeout)
		synctest.Wait()
		if p.waitForPong.Load() || len(p.ctrlWriteCh) != 0 {
			t.Fatal("receive idle triggered ping")
		}
		time.Sleep(defaultKeepaliveTick)
		synctest.Wait()
		if !p.waitForPong.Load() || len(p.ctrlWriteCh) != 1 {
			t.Fatal("send idle failed to trigger ping")
		}
	})
}
