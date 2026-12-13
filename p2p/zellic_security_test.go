package p2p

import (
	"bytes"
	"net"
	"testing"
	"time"

	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

func TestWriteBudgetPerPeerAndGlobalEviction(t *testing.T) {
	// 1. Per-peer write budget evicts a slow reader without deadlocking.
	c1, c2 := net.Pipe()
	defer c2.Close()
	p := NewPeer(c1, "slow-peer", false, &testHandler{})
	p.budget = newWriteBudget(1024, 4096)
	p.Start()
	defer p.Stop()

	// Enqueue frames without reading from c2 so outbound bytes accumulate.
	payload := bytes.Repeat([]byte{'a'}, 600)
	p.Send(MsgBlock, payload)
	p.Send(MsgBlock, payload)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !p.IsClosed() {
		time.Sleep(10 * time.Millisecond)
	}
	if !p.IsClosed() {
		t.Fatal("expected slow peer exceeding per-peer writeBudget to be closed")
	}

	// 2. Global write budget selects and evicts the worst offender across peers.
	budget := newWriteBudget(2000, 1500)
	a1, a2 := net.Pipe()
	b1, b2 := net.Pipe()
	defer a2.Close()
	defer b2.Close()
	pa := NewPeer(a1, "peer-a", false, &testHandler{})
	pb := NewPeer(b1, "peer-b", false, &testHandler{})
	pa.budget = budget
	pb.budget = budget
	pa.Start()
	pb.Start()
	defer pa.Stop()
	defer pb.Stop()

	if !pa.TrySend(MsgBlock, bytes.Repeat([]byte{'x'}, 400)) {
		t.Fatal("expected smaller-backlog peer-a TrySend to succeed")
	}
	// Self-eviction on global writeBudget exhaustion must return false from TrySend
	// while still closing worst offender pb.
	if pb.TrySend(MsgBlock, bytes.Repeat([]byte{'y'}, 1200)) {
		t.Fatal("expected self-evicted peer-b TrySend to return false on global budget exhaustion")
	}

	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !pb.IsClosed() {
		time.Sleep(10 * time.Millisecond)
	}
	if !pb.IsClosed() {
		t.Fatal("expected worst-offender peer-b exceeding global writeBudget to be closed")
	}
	if pa.IsClosed() {
		t.Fatal("expected smaller-backlog peer-a to remain open after evicting worst offender")
	}

	// 3. Same self-eviction guarantee for TrySendPrepared on global writeBudget exhaustion.
	budgetPrep := newWriteBudget(2000, 1500)
	c1a, c2a := net.Pipe()
	c1b, c2b := net.Pipe()
	defer c2a.Close()
	defer c2b.Close()
	ppa := NewPeer(c1a, "prep-a", false, &testHandler{})
	ppb := NewPeer(c1b, "prep-b", false, &testHandler{})
	ppa.budget = budgetPrep
	ppb.budget = budgetPrep
	ppa.Start()
	ppb.Start()
	defer ppa.Stop()
	defer ppb.Stop()

	if !ppa.TrySendPrepared(NewPreparedMsg(MsgBlock, bytes.Repeat([]byte{'x'}, 400))) {
		t.Fatal("expected smaller-backlog prep-a TrySendPrepared to succeed")
	}
	if ppb.TrySendPrepared(NewPreparedMsg(MsgBlock, bytes.Repeat([]byte{'y'}, 1200))) {
		t.Fatal("expected self-evicted prep-b TrySendPrepared to return false on global budget exhaustion")
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !ppb.IsClosed() {
		time.Sleep(10 * time.Millisecond)
	}
	if !ppb.IsClosed() {
		t.Fatal("expected worst-offender prep-b exceeding global writeBudget to be closed")
	}
	if ppa.IsClosed() {
		t.Fatal("expected smaller-backlog prep-a to remain open after evicting worst offender")
	}
}

func TestServerPreHandshakeSizeLimitBannedRejectionAndTrustedSem(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 10,
		MaxConnectionsWithSameIP: 10,
		NetworkID:                11111,
		ExternalIP:               "127.0.0.1",
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	// 1. Oversized pre-handshake frame (> MaxHandshakeMessageSize = 1024) must be rejected.
	conn, err := net.DialTimeout("tcp", srv.ListenAddr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = WriteMsg(conn, MsgLibp2pHello, bytes.Repeat([]byte{0x42}, int(MaxHandshakeMessageSize)+16))
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	if _, rerr := conn.Read(buf); rerr == nil {
		t.Fatal("expected oversized pre-handshake frame to close connection")
	}

	// 2. Banned IP is rejected pre-read with Hello(DisconnectCodeTimeBanned) even
	// if inboundSem is completely full.
	srv.BanIP("127.0.0.1", 5*time.Second)
	filled := 0
	for filled < cap(srv.inboundSem) {
		select {
		case srv.inboundSem <- struct{}{}:
			filled++
		default:
			filled = cap(srv.inboundSem)
		}
	}
	defer func() {
		for i := 0; i < filled; i++ {
			<-srv.inboundSem
		}
	}()

	bannedConn, err := net.DialTimeout("tcp", srv.ListenAddr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer bannedConn.Close()
	_ = bannedConn.SetReadDeadline(time.Now().Add(time.Second))
	code, payload, err := ReadMsgLimit(bannedConn, MaxHandshakeMessageSize)
	if err != nil {
		t.Fatalf("expected pre-handshake ban Hello frame, got err=%v", err)
	}
	if code != MsgLibp2pHello {
		t.Fatalf("frame code = %#x, want MsgLibp2pHello", code)
	}
	hello, err := ParseHello(payload)
	if err != nil {
		t.Fatalf("ParseHello: %v", err)
	}
	if hello.Code != DisconnectCodeTimeBanned {
		t.Fatalf("hello.Code = %d, want DisconnectCodeTimeBanned (%d)", hello.Code, DisconnectCodeTimeBanned)
	}
}

func TestServerIPv4OnlyModeZoneStripAndIPv6Slash64Quarantine(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr: ":0",
		EnableIPv6: false,
		NetworkID:  11111,
		ExternalIP: "127.0.0.1",
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	// Listener must bind IPv4-only when EnableIPv6 is false (Zellic 3.16).
	if tcpAddr, ok := srv.listener.Addr().(*net.TCPAddr); ok {
		if tcpAddr.IP.To4() == nil {
			t.Fatalf("expected IPv4 listener when EnableIPv6=false, got %v", tcpAddr)
		}
	}

	// Zone IDs must be stripped from ipLimitKey, and IPv4-mapped IPv6 normalized to IPv4.
	if got, want := ipLimitKey("fe80::1%en0"), ipLimitKey("fe80::2%en1"); got != want {
		t.Fatalf("expected same /64 ipLimitKey after zone stripping: %q vs %q", got, want)
	}
	if got, want := ipLimitKey("::ffff:198.51.100.1"), ipLimitKey("198.51.100.1"); got != want {
		t.Fatalf("expected IPv4-mapped IPv6 to normalize to IPv4: %q vs %q", got, want)
	}

	// Quarantine must bucket IPv6 addresses by /64 prefix.
	srv.rejectApplicationPeer("[2001:db8:abcd:1234::1]:18888", time.Now().Add(time.Minute))
	if !srv.applicationPeerRejected("[2001:db8:abcd:1234::beef]:18888", time.Now()) {
		t.Fatal("expected sibling IPv6 address in same /64 to be quarantined")
	}
	if srv.applicationPeerRejected("[2001:db8:abcd:5678::1]:18888", time.Now()) {
		t.Fatal("unexpected quarantine match for different IPv6 /64")
	}
}

func TestPeerInboundKeepAlivePingRateLimitAndDuplicateHelloClose(t *testing.T) {
	kaPayload, err := EncodeKeepAlive(BuildKeepAlive())
	if err != nil {
		t.Fatal(err)
	}

	// 1. Two KEEP_ALIVE_PING frames within 1 second must disconnect with BAD_PROTOCOL.
	c1, c2 := net.Pipe()
	defer c2.Close()
	p := NewPeer(c1, "ping-flood", false, &testHandler{})
	p.Start()
	defer p.Stop()

	go func() {
		for {
			if _, _, err := readWrappedFrame(c2); err != nil {
				return
			}
		}
	}()

	if err := writeWrappedFrame(c2, MsgLibp2pKeepAlivePing, kaPayload); err != nil {
		t.Fatal(err)
	}
	if err := writeWrappedFrame(c2, MsgLibp2pKeepAlivePing, kaPayload); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !p.IsClosed() {
		time.Sleep(10 * time.Millisecond)
	}
	if !p.IsClosed() {
		t.Fatal("expected >1/s inbound KEEP_ALIVE_PING to close peer")
	}

	// 2. Duplicate post-handshake MsgLibp2pHello must send DUP_HANDSHAKE and close.
	d1, d2 := net.Pipe()
	defer d2.Close()
	p2 := NewPeer(d1, "dup-hello", false, &testHandler{})
	p2.Start()
	defer p2.Stop()

	if err := writeWrappedFrame(d2, MsgLibp2pHello, []byte{}); err != nil {
		t.Fatal(err)
	}
	_ = d2.SetReadDeadline(time.Now().Add(time.Second))
	code, payload, err := readWrappedFrame(d2)
	if err != nil {
		t.Fatalf("expected disconnect frame on duplicate Hello: %v", err)
	}
	if code != MsgLibp2pDisconnect {
		t.Fatalf("expected MsgLibp2pDisconnect (%#x), got %#x", MsgLibp2pDisconnect, code)
	}
	dm, err := ParseDisconnect(payload)
	if err != nil {
		t.Fatalf("ParseDisconnect: %v", err)
	}
	if dm.Reason != p2ppb.DisconnectReason_DUP_HANDSHAKE {
		t.Fatalf("disconnect reason = %v, want DUP_HANDSHAKE", dm.Reason)
	}
}
