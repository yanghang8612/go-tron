package p2p

import (
	"io"
	"net"
	"testing"
	"time"

	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

// newTestServer builds a minimal Server suitable for handshake testing.
// Both sides have matching NetworkID/Version by default.
func newTestServer(nodeIDByte byte, networkID int32, port int32) *Server {
	id := make([]byte, 64)
	id[0] = nodeIDByte
	return &Server{
		config: ServerConfig{
			MaxPeers:                 30,
			MaxConnectionsWithSameIP: defaultMaxConnectionsWithSameIP,
			NodeID:                   id,
			NetworkID:                networkID,
			Version:                  Libp2pProtocolVersion,
			ExternalIP:               "127.0.0.1",
			Port:                     port,
		},
		peers:       make(map[string]*Peer),
		peerNodeIDs: make(map[string]string),
		quit:        make(chan struct{}),
	}
}

// dialPair returns two connected TCP net.Conn using a loopback listener.
// net.Pipe() is synchronous (no kernel buffer) and deadlocks when both sides
// write before reading, which is exactly what performLibp2pHandshake does.
// Real TCP connections have kernel-buffered sends, avoiding the deadlock.
func dialPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		c, err := ln.Accept()
		ch <- result{c, err}
	}()

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	r := <-ch
	if r.err != nil {
		client.Close()
		t.Fatalf("accept: %v", r.err)
	}
	t.Cleanup(func() {
		client.Close()
		r.conn.Close()
	})
	return client, r.conn
}

// TestPerformLibp2pHandshakeSuccess checks that two compatible peers can
// complete the libp2p HANDSHAKE_HELLO exchange without error.
func TestPerformLibp2pHandshakeSuccess(t *testing.T) {
	a, b := dialPair(t)

	srvA := newTestServer(0xAA, 1, 18888)
	srvB := newTestServer(0xBB, 1, 18889)

	errA := make(chan error, 1)
	errB := make(chan error, 1)
	go func() {
		_, err := srvA.performLibp2pHandshake(a, "peer-b", false)
		errA <- err
	}()
	go func() {
		_, err := srvB.performLibp2pHandshake(b, "peer-a", true)
		errB <- err
	}()

	select {
	case err := <-errA:
		if err != nil {
			t.Fatalf("A handshake: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("A timed out")
	}
	select {
	case err := <-errB:
		if err != nil {
			t.Fatalf("B handshake: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("B timed out")
	}
}

// TestPerformLibp2pHandshakeNetworkMismatch ensures that a NetworkID mismatch
// causes at least one side to reject the handshake.
func TestPerformLibp2pHandshakeNetworkMismatch(t *testing.T) {
	a, b := dialPair(t)

	srvA := newTestServer(0xAA, 1, 18888)
	srvB := newTestServer(0xBB, 999, 18889) // different network

	errA := make(chan error, 1)
	errB := make(chan error, 1)
	go func() {
		_, err := srvA.performLibp2pHandshake(a, "peer-b", false)
		errA <- err
	}()
	go func() {
		_, err := srvB.performLibp2pHandshake(b, "peer-a", true)
		errB <- err
	}()

	var aErr, bErr error
	select {
	case aErr = <-errA:
	case <-time.After(5 * time.Second):
		t.Fatal("A timed out")
	}
	select {
	case bErr = <-errB:
	case <-time.After(5 * time.Second):
		t.Fatal("B timed out")
	}
	if aErr == nil && bErr == nil {
		t.Fatal("expected at least one side to reject; both accepted")
	}
}

// TestPerformLibp2pHandshakeVersionNegotiation ensures Version=0 falls back to
// uncompressed post-handshake framing while negative Version is rejected.
func TestPerformLibp2pHandshakeVersionNegotiation(t *testing.T) {
	a, b := dialPair(t)

	srvA := newTestServer(0xAA, 1, 18888)
	srvB := newTestServer(0xBB, 1, 18889)
	srvB.config.Version = 0 // legacy uncompressed libp2p v0

	errA := make(chan error, 1)
	errB := make(chan error, 1)
	var gotHello *p2ppb.HelloMessage
	go func() {
		var err error
		gotHello, err = srvA.performLibp2pHandshake(a, "peer-b", false)
		errA <- err
	}()
	go func() {
		_, err := srvB.performLibp2pHandshake(b, "peer-a", true)
		errB <- err
	}()

	if err := <-errA; err != nil {
		t.Fatalf("A handshake failed against version=0: %v", err)
	}
	if err := <-errB; err != nil {
		t.Fatalf("B handshake failed against version=1: %v", err)
	}
	if SupportCompress(srvA.config.Version, gotHello.Version) {
		t.Fatal("expected uncompressed negotiation when peer advertises Version=0")
	}

	// Negative version must be rejected.
	c, d := dialPair(t)
	srvB.config.Version = -1
	go func() {
		_, err := srvA.performLibp2pHandshake(c, "peer-b", false)
		errA <- err
	}()
	go func() {
		_, err := srvB.performLibp2pHandshake(d, "peer-a", true)
		errB <- err
	}()
	aErr, bErr := <-errA, <-errB
	if aErr == nil && bErr == nil {
		t.Fatal("expected rejection for negative Version")
	}
}

func TestInboundStatusProbeAndCapacityHelloCode(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   1,
		NetworkID:  1,
		ExternalIP: "127.0.0.1",
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	// Fill the single peer slot so we also verify STATUS works at capacity.
	cDummy, _ := net.Pipe()
	dummyPeer := NewPeer(cDummy, "198.51.100.1:18888", false, &testHandler{})
	srv.mu.Lock()
	srv.peers["198.51.100.1:18888"] = dummyPeer
	srv.mu.Unlock()
	defer func() {
		srv.mu.Lock()
		delete(srv.peers, "198.51.100.1:18888")
		srv.mu.Unlock()
		cDummy.Close()
	}()

	// 1) STATUS probe gets StatusMessage reply.
	c1, err := net.Dial("tcp", srv.ListenAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	_ = c1.SetDeadline(time.Now().Add(2 * time.Second))
	st := BuildStatusMessage(makeEndpoint(nodeID64()), 1, 10, 0)
	stBytes, _ := EncodeStatus(st)
	if err := WriteMsg(c1, MsgLibp2pStatus, stBytes); err != nil {
		t.Fatal(err)
	}
	code, payload, err := ReadMsg(c1)
	if err != nil {
		t.Fatalf("read status response: %v", err)
	}
	if code != MsgLibp2pStatus {
		t.Fatalf("expected MsgLibp2pStatus (0xFC), got %#x", code)
	}
	resp, err := ParseStatus(payload)
	if err != nil {
		t.Fatal(err)
	}
	if resp.MaxConnections != 1 || resp.CurrentConnections != 1 {
		t.Fatalf("unexpected status counts: max=%d cur=%d", resp.MaxConnections, resp.CurrentConnections)
	}

	// 2) Full Hello when at capacity receives HelloMessage(TOO_MANY_PEERS=1).
	c2, err := net.Dial("tcp", srv.ListenAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	_ = c2.SetDeadline(time.Now().Add(2 * time.Second))
	helloBytes, _ := EncodeHello(BuildHelloMessage(makeEndpoint(nodeID64()), 1, DisconnectCodeNormal))
	if err := WriteMsg(c2, MsgLibp2pHello, helloBytes); err != nil {
		t.Fatal(err)
	}
	code, payload, err = ReadMsg(c2)
	if err != nil {
		t.Fatalf("read hello rejection: %v", err)
	}
	if code != MsgLibp2pHello {
		t.Fatalf("expected Hello rejection frame, got %#x", code)
	}
	rejHello, err := ParseHello(payload)
	if err != nil {
		t.Fatal(err)
	}
	if rejHello.Code != DisconnectCodeTooManyPeers {
		t.Fatalf("expected Hello.Code=%d, got %d", DisconnectCodeTooManyPeers, rejHello.Code)
	}
}

// writeWrappedFrame wraps [code][payload] in a CompressMessage and writes the
// complete frame (varint32-prefixed). Used by tests that simulate a remote
// peer's post-handshake traffic into our Peer's conn.
func writeWrappedFrame(w io.Writer, code byte, payload []byte) error {
	body, err := WrapPostHandshake(code, payload)
	if err != nil {
		return err
	}
	return WriteFrameBody(w, body)
}

// readWrappedFrame reads one varint32-prefixed frame, unwraps the
// CompressMessage, and returns the real (code, payload).
func readWrappedFrame(r io.Reader) (byte, []byte, error) {
	body, err := ReadFrameBody(r)
	if err != nil {
		return 0, nil, err
	}
	return UnwrapPostHandshake(body)
}

// TestPeerReadLoopInterceptsLibp2pCodes verifies that the readLoop intercepts
// libp2p control codes and never forwards them to the application handler.
func TestPeerReadLoopInterceptsLibp2pCodes(t *testing.T) {
	c1, c2 := net.Pipe()
	h := &testHandler{}
	p := NewPeer(c1, "test", false, h)
	p.Start()
	defer p.Stop()

	// Drain any outgoing messages from c2 in a background goroutine so that
	// net.Pipe()'s synchronous writes don't deadlock. (A KEEP_ALIVE_PING causes
	// the writeLoop to respond with a PONG, which blocks until c2 is read.)
	go func() {
		for {
			if _, _, err := readWrappedFrame(c2); err != nil {
				return
			}
		}
	}()

	// Send valid keepalive control frames (filtered before handler).
	kaPayload, err := EncodeKeepAlive(BuildKeepAlive())
	if err != nil {
		t.Fatalf("encode keepalive: %v", err)
	}
	for _, code := range []byte{MsgLibp2pKeepAlivePing, MsgLibp2pKeepAlivePong} {
		if err := writeWrappedFrame(c2, code, kaPayload); err != nil {
			t.Fatalf("write code %#x: %v", code, err)
		}
	}

	// Also send an application message to verify routing is still working.
	if err := writeWrappedFrame(c2, MsgPing, nil); err != nil {
		t.Fatalf("write MsgPing: %v", err)
	}

	// Wait for the application message to arrive.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		n := len(h.messages)
		h.mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	h.mu.Lock()
	if len(h.messages) != 1 {
		h.mu.Unlock()
		t.Fatalf("expected 1 application message, got %d", len(h.messages))
	}
	if h.messages[0].code != MsgPing {
		got := h.messages[0].code
		h.mu.Unlock()
		t.Fatalf("expected MsgPing, got %#x", got)
	}
	h.mu.Unlock()

	// Post-handshake Status/Hello control frames must close the peer rather than
	// reaching the application handler (libp2p 2.3.0).
	if err := writeWrappedFrame(c2, MsgLibp2pStatus, nil); err != nil {
		t.Fatalf("write MsgLibp2pStatus: %v", err)
	}
	closeDeadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(closeDeadline) && !p.IsClosed() {
		time.Sleep(10 * time.Millisecond)
	}
	if !p.IsClosed() {
		t.Fatal("expected post-handshake MsgLibp2pStatus to close peer")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.messages) != 1 {
		t.Fatalf("post-handshake status must not reach app handler, got %d messages", len(h.messages))
	}
}

// TestPeerKeepalivePingPong verifies that when a PING arrives the peer echoes
// a PONG back on the same connection.
func TestPeerKeepalivePingPong(t *testing.T) {
	c1, c2 := net.Pipe()
	h := &testHandler{}
	p := NewPeer(c1, "test-ping", false, h)
	p.Start()
	defer p.Stop()

	// Send a valid KEEP_ALIVE_PING payload, CompressMessage-wrapped.
	pingPayload, err := EncodeKeepAlive(BuildKeepAlive())
	if err != nil {
		t.Fatalf("encode ping: %v", err)
	}
	if err := writeWrappedFrame(c2, MsgLibp2pKeepAlivePing, pingPayload); err != nil {
		t.Fatalf("write ping: %v", err)
	}

	c2.SetDeadline(time.Now().Add(2 * time.Second))
	defer c2.SetDeadline(time.Time{})

	code, payload, err := readWrappedFrame(c2)
	if err != nil {
		t.Fatalf("read pong: %v", err)
	}
	if code != MsgLibp2pKeepAlivePong {
		t.Fatalf("expected PONG (%#x), got %#x", MsgLibp2pKeepAlivePong, code)
	}
	if _, err := ParseKeepAlive(payload); err != nil {
		t.Fatalf("invalid pong keepalive payload: %v", err)
	}
}

// TestPeerDisconnectMsgCloses verifies that receiving a DISCONNECT message
// causes the peer to close (handler.OnPeerDisconnected fires).
func TestPeerDisconnectMsgCloses(t *testing.T) {
	c1, c2 := net.Pipe()
	h := &testHandler{}
	p := NewPeer(c1, "test-disc", false, h)
	p.Start()

	// Build and send a DISCONNECT message.
	dm := BuildDisconnect(p2ppb.DisconnectReason_DIFFERENT_VERSION)
	body, err := EncodeDisconnect(dm)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeWrappedFrame(c2, MsgLibp2pDisconnect, body); err != nil {
		t.Fatalf("write disconnect: %v", err)
	}

	// Wait for the handler to be notified.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		n := len(h.disconnected)
		h.mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.disconnected) == 0 {
		t.Fatal("expected OnPeerDisconnected to be called after DISCONNECT message")
	}
}
