package p2p

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/p2p/discover"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type shutdownBlockingHandler struct {
	testHandler
	entered chan struct{}
	release chan struct{}
}

func (h *shutdownBlockingHandler) OnPeerConnected(p *Peer) {
	close(h.entered)
	<-h.release
	h.testHandler.OnPeerConnected(p)
}

func awaitShutdownSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for shutdown boundary")
	}
}

// An outbound callback can still be using chain storage after the maintenance
// loop exits. Stop must join it before the caller closes that storage.
func TestServerStopJoinsOutboundCallback(t *testing.T) {
	remote := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0"}, &testHandler{})
	if err := remote.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = remote.Stop() }()
	h := &shutdownBlockingHandler{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(h.release) }) }
	defer release()
	client := NewServer(ServerConfig{}, h)
	added := make(chan error, 1)
	go func() { added <- client.AddPeer(remote.ListenAddr()) }()
	awaitShutdownSignal(t, h.entered)
	stopped := make(chan struct{})
	go func() { _ = client.Stop(); close(stopped) }()
	awaitShutdownSignal(t, client.quit)
	select {
	case <-stopped:
		t.Fatal("Stop returned while OnPeerConnected still owned chain access")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	awaitShutdownSignal(t, stopped)
	if err := <-added; err != nil {
		t.Fatal(err)
	}
	if client.PeerCount() != 0 {
		t.Fatal("peer remained after Stop")
	}
	if err := client.AddPeer(remote.ListenAddr()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("late AddPeer = %v, want closed", err)
	}
	if err := client.addPeerConn(nil, "late", false); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("late addPeerConn = %v, want closed", err)
	}
}

// Complete an admitted handshake only after Stop closes admission. It must
// never publish a peer or invoke the application callback.
func TestServerStopRejectsFinishingHandshake(t *testing.T) {
	h := &testHandler{}
	srv := NewServer(ServerConfig{}, h)
	local, remote := net.Pipe()
	defer func() { _ = local.Close() }()
	defer func() { _ = remote.Close() }()
	_ = remote.SetDeadline(time.Now().Add(3 * time.Second))
	added := make(chan error, 1)
	go func() { added <- srv.addPeerConn(local, "pending", false) }()
	code, _, err := ReadMsg(remote)
	if err != nil || code != MsgLibp2pHello {
		t.Fatalf("initial handshake: code=%v err=%v", code, err)
	}
	stopped := make(chan struct{})
	go func() { _ = srv.Stop(); close(stopped) }()
	awaitShutdownSignal(t, srv.quit)
	other := NewServer(ServerConfig{}, &testHandler{})
	hello, err := EncodeHello(BuildHelloMessage(other.LocalEndpoint(), srv.config.NetworkID, 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteMsg(remote, MsgLibp2pHello, hello); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-added:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("handshake after stop = %v, want closed", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("handshake did not exit")
	}
	awaitShutdownSignal(t, stopped)
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.connected) != 0 || srv.PeerCount() != 0 {
		t.Fatal("handshake published a peer after stop")
	}
}

type disconnectBlockingHandler struct {
	testHandler
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	exited    atomic.Bool
}

func (h *disconnectBlockingHandler) OnPeerDisconnected(p *Peer) {
	h.enterOnce.Do(func() { close(h.entered) })
	<-h.release
	h.exited.Store(true)
	h.testHandler.OnPeerDisconnected(p)
}

// NET-04: Server.Stop() (both single and concurrent callers) must wait until
// every admitted peer's OnPeerDisconnected callback has returned, even when
// removePeer(p) already deleted p from s.peers before Stop() started.
func TestServerStopWaitsForOnPeerDisconnectedAndConcurrentStop(t *testing.T) {
	remote := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0"}, &testHandler{})
	if err := remote.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = remote.Stop() }()

	h := &disconnectBlockingHandler{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(h.release) }) }
	defer release()

	client := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0"}, h)
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	if err := client.AddPeer(remote.ListenAddr()); err != nil {
		t.Fatal(err)
	}
	if client.PeerCount() != 1 {
		t.Fatalf("expected 1 peer, got %d", client.PeerCount())
	}

	// Trigger disconnect from the remote side so client's readLoop executes
	// removePeer(p) BEFORE entering h.OnPeerDisconnected(p) and blocking there.
	_ = remote.Stop()
	awaitShutdownSignal(t, h.entered)

	// Confirm p is already gone from client.peers while OnPeerDisconnected is still running.
	if got := client.PeerCount(); got != 0 {
		t.Fatalf("expected PeerCount=0 after removePeer, got %d", got)
	}

	// Launch two concurrent Server.Stop() callers — NEITHER may return early.
	stop1 := make(chan struct{})
	stop2 := make(chan struct{})
	go func() { _ = client.Stop(); close(stop1) }()
	go func() { _ = client.Stop(); close(stop2) }()

	select {
	case <-stop1:
		t.Fatal("first Server.Stop() returned while OnPeerDisconnected was still running")
	case <-stop2:
		t.Fatal("concurrent Server.Stop() returned while OnPeerDisconnected was still running")
	case <-time.After(80 * time.Millisecond):
	}

	release()
	awaitShutdownSignal(t, stop1)
	awaitShutdownSignal(t, stop2)
	if !h.exited.Load() {
		t.Fatal("Server.Stop() returned before OnPeerDisconnected finished")
	}
}

// NET-35: Repeated Server.Start() rejects without leaking listeners or racing
// ListenAddr(), and Start() after Stop() returns ErrServerStopped.
func TestServerStartLifecycleGuards(t *testing.T) {
	srv := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0"}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatalf("first Start failed: %v", err)
	}
	firstAddr := srv.ListenAddr()
	if firstAddr == "" {
		t.Fatal("expected non-empty ListenAddr after Start")
	}

	// Second Start must fail and must not overwrite listener.
	if err := srv.Start(); !errors.Is(err, ErrServerRunning) {
		t.Fatalf("second Start = %v, want ErrServerRunning", err)
	}
	if got := srv.ListenAddr(); got != firstAddr {
		t.Fatalf("ListenAddr changed after rejected Start: got %q want %q", got, firstAddr)
	}

	// Concurrent Start + ListenAddr stress under -race.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = srv.Start()
			_ = srv.ListenAddr()
		}()
	}
	wg.Wait()

	if err := srv.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	// Idempotent second Stop.
	if err := srv.Stop(); err != nil {
		t.Fatalf("second Stop failed: %v", err)
	}
	// Post-stop Start must be rejected cleanly.
	if err := srv.Start(); !errors.Is(err, ErrServerStopped) {
		t.Fatalf("Start after Stop = %v, want ErrServerStopped", err)
	}
}

// NET-05: Firing >64 real UDP MsgPong replies whose TCP targets tarpit handshakes
// must NOT saturate UDP discovery packetSem workers or stall UDP Ping/Pong
// processing, and Server.Stop() must return promptly (< 1s).
func TestDiscoveryAddDiscoveredPeerNonBlockingAndPromptShutdown(t *testing.T) {
	const tarpitCount = 72 // strictly > discover maxPacketWorkers (64)

	type tarpitNode struct {
		tcpLn   net.Listener
		udpConn *net.UDPConn
		addr    string
		nodeID  []byte
	}
	var acceptedMu sync.Mutex
	var acceptedConns []net.Conn
	var acceptWG sync.WaitGroup
	nodes := make([]*tarpitNode, 0, tarpitCount)
	defer func() {
		for _, n := range nodes {
			_ = n.tcpLn.Close()
			_ = n.udpConn.Close()
		}
		acceptWG.Wait()
		acceptedMu.Lock()
		for _, c := range acceptedConns {
			_ = c.Close()
		}
		acceptedMu.Unlock()
	}()

	for len(nodes) < tarpitCount {
		tcpLn, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := tcpLn.Addr().(*net.TCPAddr).Port
		udpConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
		if err != nil {
			_ = tcpLn.Close()
			continue
		}
		idx := len(nodes) + 1
		id := bytes.Repeat([]byte{byte(idx)}, discover.NodeIDLen)
		// Distribute the responders over eight bins so every Pong is admitted.
		id[0] = 0xee ^ (0x80 >> (idx % 8))
		id[1] = byte(idx)
		tn := &tarpitNode{
			tcpLn:   tcpLn,
			udpConn: udpConn,
			addr:    fmt.Sprintf("127.0.0.1:%d", port),
			nodeID:  id,
		}
		nodes = append(nodes, tn)
		// Accept TCP connections and intentionally hold them open (tarpitting the 10s handshake).
		acceptWG.Add(1)
		go func(ln net.Listener) {
			defer acceptWG.Done()
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				acceptedMu.Lock()
				acceptedConns = append(acceptedConns, c)
				acceptedMu.Unlock()
			}
		}(tcpLn)
	}

	discID := bytes.Repeat([]byte{0xEE}, discover.NodeIDLen)
	discSvc, err := discover.NewServiceWithIPv6("127.0.0.1:0", discID, 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer discSvc.Stop()

	var discoveredCount atomic.Int32
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 100,
		MaxConnectionsWithSameIP: tarpitCount, // deliberately saturate the worker pool on loopback
		NetworkID:                11111,
		Discovery:                discSvc,
		DialTimeout:              5 * time.Second,
		DialThrottleInterval:     -1,
	}, &testHandler{})
	discSvc.SetOnNewPeer(func(addr string) {
		srv.AddDiscoveredPeer(addr)
		discoveredCount.Add(1)
	})

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Stop() }()

	svcUDP := discSvc.LocalAddr().(*net.UDPAddr)
	encodePong := func(n *tarpitNode) ([]byte, error) {
		return discover.EncodeMessage(discover.MsgPong, &corepb.PongMessage{
			From: &corepb.Endpoint{
				NodeId:  n.nodeID,
				Address: []byte("127.0.0.1"),
				Port:    int32(n.udpConn.LocalAddr().(*net.UDPAddr).Port),
			},
			Echo:      11111,
			Timestamp: time.Now().UnixMilli(),
		})
	}

	// Start UDP responders for all 72 tarpit nodes so each replies MsgPong upon MsgPing.
	// Deliberately suppress the very first MsgPong for nodes[0] so the direct
	// MsgPong retransmission path is exercised and verified on every run.
	stopResponders := make(chan struct{})
	var responderWG sync.WaitGroup
	var droppedFirstPong atomic.Bool
	for i, tn := range nodes {
		responderWG.Add(1)
		go func(idx int, n *tarpitNode) {
			defer responderWG.Done()
			buf := make([]byte, 4096)
			for {
				select {
				case <-stopResponders:
					return
				default:
				}
				_ = n.udpConn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
				rn, from, err := n.udpConn.ReadFromUDP(buf)
				if err != nil {
					var ne net.Error
					if errors.As(err, &ne) && ne.Timeout() {
						continue
					}
					return
				}
				msgType, _, err := discover.DecodeMessage(buf[:rn])
				if err != nil || msgType != discover.MsgPing {
					continue
				}
				if idx == 0 && droppedFirstPong.CompareAndSwap(false, true) {
					continue
				}
				if pongPkt, err := encodePong(n); err == nil {
					_, _ = n.udpConn.WriteToUDP(pongPkt, from)
				}
			}
		}(i, tn)
	}
	defer func() {
		close(stopResponders)
		for _, tn := range nodes {
			_ = tn.udpConn.Close()
		}
		responderWG.Wait()
	}()

	deliverWave := func(subset []*tarpitNode) {
		waveAddrs := make([]string, len(subset))
		for i, n := range subset {
			waveAddrs[i] = n.addr
		}
		discSvc.AddBootstrap(waveAddrs)
		waveDeadline := time.Now().Add(3 * time.Second)
		lastRetry := time.Now()
		for time.Now().Before(waveDeadline) {
			var missing []*tarpitNode
			srv.dialMu.Lock()
			for _, n := range subset {
				if _, ok := srv.dialPending[canonicalPeerAddr(n.addr)]; !ok {
					missing = append(missing, n)
				}
			}
			srv.dialMu.Unlock()
			if len(missing) == 0 {
				return
			}
			// Retransmit MsgPong directly from each missing responder to svcUDP
			// (AddBootstrap deduplicates seedSet, while pendingPings[key] stays armed).
			if time.Since(lastRetry) >= 50*time.Millisecond {
				for _, n := range missing {
					if pongPkt, err := encodePong(n); err == nil {
						_, _ = n.udpConn.WriteToUDP(pongPkt, svcUDP)
					}
				}
				lastRetry = time.Now()
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("wave delivery timed out before all %d targets entered srv.dialPending", len(subset))
	}

	const waveSize = tarpitCount / 2 // 36 < maxPacketWorkers (64)
	deliverWave(nodes[:waveSize])
	if !droppedFirstPong.Load() {
		t.Fatal("expected first MsgPong suppression on nodes[0] to exercise retransmit recovery")
	}
	deliverWave(nodes[waveSize:])

	// Wait until all 72 MsgPong callbacks have submitted AddDiscoveredPeer,
	// all 32 dial workers are saturated in live handshakes, and the remaining
	// distinct targets are queued in srv.dialQueue / srv.dialPending.
	deadline := time.Now().Add(3 * time.Second)
	var liveHandshakes, activeWorkers, queuedDials, pendingDials int
	for time.Now().Before(deadline) {
		srv.mu.RLock()
		liveHandshakes = len(srv.handshakeConns)
		srv.mu.RUnlock()
		srv.dialMu.Lock()
		activeWorkers = srv.dialWorkers
		queuedDials = len(srv.dialQueue)
		pendingDials = len(srv.dialPending)
		srv.dialMu.Unlock()
		if discoveredCount.Load() >= tarpitCount &&
			activeWorkers == maxDialWorkers &&
			liveHandshakes == maxDialWorkers &&
			queuedDials >= tarpitCount-maxDialWorkers &&
			pendingDials == tarpitCount {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := discoveredCount.Load(); got < tarpitCount {
		t.Fatalf("discoveredCount = %d, want %d (packetSem workers blocked!)", got, tarpitCount)
	}
	if activeWorkers != maxDialWorkers || liveHandshakes != maxDialWorkers {
		t.Fatalf("expected full 32-worker handshake saturation before Stop: workers=%d handshakes=%d want %d",
			activeWorkers, liveHandshakes, maxDialWorkers)
	}
	if queuedDials < tarpitCount-maxDialWorkers || pendingDials != tarpitCount {
		t.Fatalf("expected queued dial backlog before Stop: queued=%d pending=%d (want queued>=%d pending=%d)",
			queuedDials, pendingDials, tarpitCount-maxDialWorkers, tarpitCount)
	}

	// While tarpitted TCP handshakes are actively outstanding, UDP Ping/Pong on
	// discSvc must remain immediately responsive.
	probeUDP, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer probeUDP.Close()
	probePort := probeUDP.LocalAddr().(*net.UDPAddr).Port
	pingPkt, err := discover.EncodeMessage(discover.MsgPing, &corepb.PingMessage{
		From: &corepb.Endpoint{
			NodeId:  bytes.Repeat([]byte{0xDD}, discover.NodeIDLen),
			Address: []byte("127.0.0.1"),
			Port:    int32(probePort),
		},
		To: &corepb.Endpoint{
			Address: []byte("127.0.0.1"),
			Port:    int32(svcUDP.Port),
		},
		Version:   11111,
		Timestamp: time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := probeUDP.WriteToUDP(pingPkt, svcUDP); err != nil {
		t.Fatalf("probe WriteToUDP: %v", err)
	}
	buf := make([]byte, 4096)
	_ = probeUDP.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	n, _, err := probeUDP.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("UDP discovery unresponsive while tarpitted TCP dials in flight: %v", err)
	}
	msgType, _, err := discover.DecodeMessage(buf[:n])
	if err != nil || (msgType != discover.MsgPong && msgType != discover.MsgPing) {
		t.Fatalf("unexpected UDP reply: type=%#x err=%v", msgType, err)
	}

	// Verify worker saturation, handshakes, and queued backlog are STILL active right before Stop.
	srv.mu.RLock()
	stillOutstanding := len(srv.handshakeConns)
	srv.mu.RUnlock()
	srv.dialMu.Lock()
	stillWorkers := srv.dialWorkers
	stillQueued := len(srv.dialQueue)
	stillPending := len(srv.dialPending)
	srv.dialMu.Unlock()
	if stillWorkers != maxDialWorkers || stillOutstanding != maxDialWorkers || stillQueued == 0 || stillPending <= maxDialWorkers {
		t.Fatalf("dial pool no longer saturated right before Stop: workers=%d handshakes=%d queued=%d pending=%d",
			stillWorkers, stillOutstanding, stillQueued, stillPending)
	}

	// Server.Stop() must cancel all in-flight dials, queued tasks, and stalled handshakes promptly (< 1s).
	stopStart := time.Now()
	if err := srv.Stop(); err != nil {
		t.Fatalf("Server.Stop failed: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > time.Second {
		t.Fatalf("Server.Stop took %v with tarpitted discovery dials, want < 1s", elapsed)
	}

	srv.mu.RLock()
	remHandshakes := len(srv.handshakeConns)
	srv.mu.RUnlock()
	srv.dialMu.Lock()
	remWorkers := srv.dialWorkers
	remQueued := len(srv.dialQueue)
	remPending := len(srv.dialPending)
	srv.dialMu.Unlock()
	if remWorkers != 0 || remQueued != 0 || remPending != 0 || remHandshakes != 0 {
		t.Fatalf("lingering dial/handshake state after Stop: workers=%d queued=%d pending=%d handshakes=%d",
			remWorkers, remQueued, remPending, remHandshakes)
	}
}

// NET-38: Outbound seed, active, cached-peer, and maintainPeers dials are all
// independently verified in flight before Stop and cancelled promptly with zero
// lingering dial workers.
func TestServerStopCancelsSeedCachedAndMaintainDials(t *testing.T) {
	type tarpitSource struct {
		name     string
		ln       net.Listener
		accepted chan net.Conn
	}
	sources := make([]*tarpitSource, 4)
	names := []string{"seed", "active", "cached", "maintain-bootstrap"}
	var allMu sync.Mutex
	var allConns []net.Conn
	var acceptWG sync.WaitGroup
	defer func() {
		for _, src := range sources {
			if src != nil && src.ln != nil {
				_ = src.ln.Close()
			}
		}
		acceptWG.Wait()
		allMu.Lock()
		for _, c := range allConns {
			_ = c.Close()
		}
		allMu.Unlock()
	}()

	for i, name := range names {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		src := &tarpitSource{
			name:     name,
			ln:       ln,
			accepted: make(chan net.Conn, 8),
		}
		sources[i] = src
		acceptWG.Add(1)
		go func(s *tarpitSource) {
			defer acceptWG.Done()
			for {
				c, err := s.ln.Accept()
				if err != nil {
					return
				}
				allMu.Lock()
				allConns = append(allConns, c)
				allMu.Unlock()
				select {
				case s.accepted <- c:
				default:
				}
			}
		}(src)
	}

	cachePath := filepath.Join(t.TempDir(), "peers.cache")
	if err := os.WriteFile(cachePath, []byte(sources[2].ln.Addr().String()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(ServerConfig{
		ListenAddr:           "127.0.0.1:0",
		MaxPeers:             30,
		NetworkID:            11111,
		SeedNodes:            []string{sources[0].ln.Addr().String()},
		ActiveNodes:          []string{sources[1].ln.Addr().String()},
		PeerCachePath:        cachePath,
		BootstrapNodes:       []string{sources[3].ln.Addr().String()},
		DialTimeout:          5 * time.Second,
		DialThrottleInterval: -1,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Stop() }()

	hasHandshakeRemotes := func(wantAddrs ...string) bool {
		srv.mu.RLock()
		defer srv.mu.RUnlock()
		remotes := make(map[string]struct{}, len(srv.handshakeConns))
		for c := range srv.handshakeConns {
			if c != nil && c.RemoteAddr() != nil {
				remotes[c.RemoteAddr().String()] = struct{}{}
			}
		}
		for _, want := range wantAddrs {
			if _, ok := remotes[want]; !ok {
				return false
			}
		}
		return true
	}

	// Phase 1: BEFORE calling maintainPeers(), verify all 3 startup dial sources
	// (seed, active, cached) independently establish TCP connections and stall in
	// srv.handshakeConns matched to their exact remote endpoints, while
	// maintain-bootstrap (sources[3]) has NOT been dialed yet.
	acceptedPerSource := make([]net.Conn, len(sources))
	for i := 0; i < 3; i++ {
		select {
		case c := <-sources[i].accepted:
			acceptedPerSource[i] = c
		case <-time.After(2 * time.Second):
			t.Fatalf("startup dial source %q never established TCP connection before maintainPeers", sources[i].name)
		}
	}
	startupDeadline := time.Now().Add(time.Second)
	for time.Now().Before(startupDeadline) {
		if hasHandshakeRemotes(
			sources[0].ln.Addr().String(),
			sources[1].ln.Addr().String(),
			sources[2].ln.Addr().String(),
		) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !hasHandshakeRemotes(
		sources[0].ln.Addr().String(),
		sources[1].ln.Addr().String(),
		sources[2].ln.Addr().String(),
	) {
		t.Fatal("expected seed, active, and cached handshakes outstanding in srv.handshakeConns before maintainPeers")
	}
	select {
	case c := <-sources[3].accepted:
		_ = c.Close()
		t.Fatal("maintain-bootstrap source was dialed before maintainPeers was invoked")
	default:
	}
	bootstrapCanon := canonicalPeerAddr(sources[3].ln.Addr().String())
	srv.dialMu.Lock()
	_, bootstrapPending := srv.dialPending[bootstrapCanon]
	srv.dialMu.Unlock()
	if bootstrapPending {
		t.Fatal("maintain-bootstrap endpoint was already in srv.dialPending before maintainPeers")
	}
	if hasHandshakeRemotes(sources[3].ln.Addr().String()) {
		t.Fatal("maintain-bootstrap endpoint was already in srv.handshakeConns before maintainPeers")
	}

	// Phase 2: Trigger maintainPeers() and independently confirm the 4th
	// maintain-bootstrap handshake enters srv.handshakeConns alongside the 3 startup ones.
	srv.maintainPeers()
	select {
	case c := <-sources[3].accepted:
		acceptedPerSource[3] = c
	case <-time.After(2 * time.Second):
		t.Fatalf("dial source %q never established TCP connection after maintainPeers", sources[3].name)
	}

	waitDeadline := time.Now().Add(time.Second)
	var liveHandshakes, activeWorkers int
	allFourMatched := false
	for time.Now().Before(waitDeadline) {
		allFourMatched = hasHandshakeRemotes(
			sources[0].ln.Addr().String(),
			sources[1].ln.Addr().String(),
			sources[2].ln.Addr().String(),
			sources[3].ln.Addr().String(),
		)
		srv.mu.RLock()
		liveHandshakes = len(srv.handshakeConns)
		srv.mu.RUnlock()
		srv.dialMu.Lock()
		activeWorkers = srv.dialWorkers
		srv.dialMu.Unlock()
		if allFourMatched && liveHandshakes >= 4 && activeWorkers >= 4 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !allFourMatched || liveHandshakes < 4 || activeWorkers < 4 {
		t.Fatalf("expected all 4 dial sources matched and outstanding before Stop (matched=%v handshakes=%d workers=%d)",
			allFourMatched, liveHandshakes, activeWorkers)
	}

	stopStart := time.Now()
	if err := srv.Stop(); err != nil {
		t.Fatalf("Server.Stop failed: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > time.Second {
		t.Fatalf("Server.Stop took %v with stalled seed/active/cached/maintain dials, want < 1s", elapsed)
	}

	srv.mu.RLock()
	remainingHandshakes := len(srv.handshakeConns)
	srv.mu.RUnlock()
	srv.dialMu.Lock()
	remainingWorkers := srv.dialWorkers
	remainingQueue := len(srv.dialQueue)
	remainingPending := len(srv.dialPending)
	srv.dialMu.Unlock()
	if remainingWorkers != 0 || remainingQueue != 0 || remainingPending != 0 || remainingHandshakes != 0 {
		t.Fatalf("lingering dial/handshake state after Stop: workers=%d queue=%d pending=%d handshakes=%d",
			remainingWorkers, remainingQueue, remainingPending, remainingHandshakes)
	}

	// Verify all 4 server-side tarpit connections observe real terminal closure
	// (io.EOF or connection reset) promptly after Stop — NEVER treat a read
	// timeout as closure.
	buf := make([]byte, 256)
	for i, c := range acceptedPerSource {
		_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		var terminalErr error
		for {
			_, err := c.Read(buf)
			if err != nil {
				terminalErr = err
				break
			}
		}
		var netErr net.Error
		if errors.As(terminalErr, &netErr) && netErr.Timeout() {
			t.Fatalf("dial source %q connection remained open (timed out instead of closing): %v", sources[i].name, terminalErr)
		}
		if !errors.Is(terminalErr, io.EOF) &&
			!errors.Is(terminalErr, syscall.ECONNRESET) &&
			!errors.Is(terminalErr, syscall.EPIPE) {
			t.Fatalf("dial source %q unexpected non-closure read error: %v", sources[i].name, terminalErr)
		}
	}
}

// NET-35 barrier: Stopping Server after Listen binds the socket but before
// Start publishes s.listener must wait until Start closes ln so an immediate
// rebind on the exact bound address succeeds as soon as Stop returns.
func TestServerStopBetweenListenBindAndPublishClosesListenerBeforeReturn(t *testing.T) {
	bound := make(chan string, 1)
	releaseListen := make(chan struct{})

	srv := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0"}, &testHandler{})
	srv.afterListen = func(ln net.Listener) {
		bound <- ln.Addr().String()
		<-releaseListen
	}

	startErr := make(chan error, 1)
	go func() {
		startErr <- srv.Start()
	}()

	var boundAddr string
	select {
	case boundAddr = <-bound:
	case <-time.After(time.Second):
		t.Fatal("Start never bound listener")
	}

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- srv.Stop()
	}()

	// Stop must wait for Start to exit the bind-to-publish window and close ln.
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned prematurely before Start closed bound listener (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseListen)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after releasing Start")
	}
	select {
	case err := <-startErr:
		if !errors.Is(err, ErrServerStopped) {
			t.Fatalf("Start = %v, want ErrServerStopped", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start did not finish")
	}

	// Immediate rebind on the exact same address must succeed with zero address-in-use window.
	rebind, err := net.Listen("tcp4", boundAddr)
	if err != nil {
		t.Fatalf("immediate rebind on %s failed after Stop returned: %v", boundAddr, err)
	}
	_ = rebind.Close()
}

// NET-05/38 + NodeDetector: When NodeDetectEnable is true and a STATUS (0xFC)
// request has been transmitted and decoded by the remote socket without reply,
// Server.Stop() must cancel ReadMsgLimit immediately (< 500ms) instead of
// waiting out the 2s probe deadline.
func TestServerStopCancelsInFlightNodeDetectorStatusProbePromptly(t *testing.T) {
	statusTarpit, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	statusReceived := make(chan error, 1)
	var recvOnce sync.Once
	var tarpitMu sync.Mutex
	var tarpitConns []net.Conn
	defer func() {
		_ = statusTarpit.Close()
		tarpitMu.Lock()
		for _, c := range tarpitConns {
			_ = c.Close()
		}
		tarpitMu.Unlock()
	}()
	go func() {
		for {
			c, err := statusTarpit.Accept()
			if err != nil {
				return
			}
			tarpitMu.Lock()
			tarpitConns = append(tarpitConns, c)
			tarpitMu.Unlock()
			go func(conn net.Conn) {
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				code, payload, err := ReadMsgLimit(conn, MaxHandshakeMessageSize)
				if err != nil {
					return
				}
				if code != MsgLibp2pStatus {
					recvOnce.Do(func() {
						statusReceived <- fmt.Errorf("expected MsgLibp2pStatus (0xFC), got %#x", code)
					})
					return
				}
				if _, err := ParseStatus(payload); err != nil {
					recvOnce.Do(func() {
						statusReceived <- fmt.Errorf("ParseStatus failed: %w", err)
					})
					return
				}
				// Valid STATUS (0xFC) received — intentionally withhold reply so
				// NodeDetector blocks in ReadMsgLimit awaiting STATUS response.
				recvOnce.Do(func() { statusReceived <- nil })
			}(c)
		}
	}()

	srv := NewServer(ServerConfig{
		ListenAddr:           "127.0.0.1:0",
		MaxPeers:             10,
		NetworkID:            11111,
		NodeDetectEnable:     true,
		BootstrapNodes:       []string{statusTarpit.Addr().String()},
		DialThrottleInterval: -1,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-statusReceived:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("statusTarpit never received valid MsgLibp2pStatus (0xFC) from NodeDetector")
	}

	stopStart := time.Now()
	if err := srv.Stop(); err != nil {
		t.Fatalf("Server.Stop failed: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > 500*time.Millisecond {
		t.Fatalf("Server.Stop took %v waiting on post-STATUS ReadMsgLimit, want < 500ms", elapsed)
	}
}
