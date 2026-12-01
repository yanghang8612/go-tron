package p2p

import (
	"bytes"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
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

	body, err := WrapPostHandshake(MsgLibp2pKeepAlivePing, []byte{0x01})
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
	unsolicited, err := WrapPostHandshake(MsgLibp2pKeepAlivePong, []byte{})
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
	solicited, err := WrapPostHandshake(MsgLibp2pKeepAlivePong, []byte{})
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
	// Send a second PING so readLoop definitely observes readTimeoutNanos == 0 and clears deadline.
	if err := WriteFrameBody(c2, pingBody); err != nil {
		t.Fatal(err)
	}
	respBody2, err := ReadFrameBody(c2)
	if err != nil {
		t.Fatalf("expected second PONG frame reply: %v", err)
	}
	code2, _, err := UnwrapPostHandshake(respBody2)
	if err != nil || code2 != MsgLibp2pKeepAlivePong {
		t.Fatalf("expected second PONG reply, got code=%#x err=%v", code2, err)
	}

	time.Sleep(150 * time.Millisecond)
	if p.closed.Load() {
		t.Fatalf("expected peer to stay open after SetReadTimeout(0), cause=%q", p.DisconnectCause())
	}
}
