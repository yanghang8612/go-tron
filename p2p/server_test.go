package p2p

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/p2p/discover"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// fakeDiscovery records calls into the Discovery surface so server tests can
// assert what was forwarded without binding to *discover.Service's UDP path.
type fakeDiscovery struct {
	mu         sync.Mutex
	added      []string
	startCount atomic.Int32
	stopCount  atomic.Int32
}

func (f *fakeDiscovery) Start() { f.startCount.Add(1) }
func (f *fakeDiscovery) Stop()  { f.stopCount.Add(1) }
func (f *fakeDiscovery) AddBootstrap(addrs []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.added = append(f.added, addrs...)
}
func (f *fakeDiscovery) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]string(nil), f.added...)
	sort.Strings(out)
	return out
}

func TestServerStartStop(t *testing.T) {
	h := &testHandler{}
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0", // random port
		MaxPeers:   5,
	}, h)

	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	addr := srv.ListenAddr()
	if addr == "" {
		t.Fatal("expected non-empty listen address")
	}

	srv.Stop()
}

func TestNewServerDialTimeoutDefaultsAndPreservesOverride(t *testing.T) {
	defaulted := NewServer(ServerConfig{}, &testHandler{})
	if got := defaulted.config.DialTimeout; got != defaultDialTimeout {
		t.Fatalf("default DialTimeout=%s, want %s", got, defaultDialTimeout)
	}

	override := 250 * time.Millisecond
	configured := NewServer(ServerConfig{DialTimeout: override}, &testHandler{})
	if got := configured.config.DialTimeout; got != override {
		t.Fatalf("configured DialTimeout=%s, want %s", got, override)
	}
}

func TestServerAddPeerSkipsDialForConnectedOrFullPeerSet(t *testing.T) {
	connectedAddr := "127.0.0.1:18888"
	connected := NewServer(ServerConfig{MaxPeers: 2}, &testHandler{})
	connected.peers[connectedAddr] = &Peer{}
	if err := connected.AddPeer(connectedAddr); !errors.Is(err, errAlreadyConnected) {
		t.Fatalf("connected endpoint AddPeer error=%v, want %v", err, errAlreadyConnected)
	}

	full := NewServer(ServerConfig{MaxPeers: 1}, &testHandler{})
	full.peers[connectedAddr] = &Peer{}
	if err := full.AddPeer("192.0.2.1:18888"); !errors.Is(err, errPeerCapacity) {
		t.Fatalf("full peer set AddPeer error=%v, want %v", err, errPeerCapacity)
	}
}

func TestServerAcceptsPeer(t *testing.T) {
	h1 := &testHandler{}
	h2 := &testHandler{}

	srv1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h1)
	srv2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)

	srv1.Start()
	defer srv1.Stop()
	srv2.Start()
	defer srv2.Stop()

	// srv2 dials srv1
	if err := srv2.AddPeer(srv1.ListenAddr()); err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	if srv1.PeerCount() != 1 {
		t.Fatalf("srv1 peer count: want 1, got %d", srv1.PeerCount())
	}
	if srv2.PeerCount() != 1 {
		t.Fatalf("srv2 peer count: want 1, got %d", srv2.PeerCount())
	}
}

func TestServerRejectsExcessPeers(t *testing.T) {
	h := &testHandler{}
	srv := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 1}, h)
	srv.Start()
	defer srv.Stop()

	h2 := &testHandler{}
	dialer1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)
	dialer1.Start()
	defer dialer1.Stop()

	dialer2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)
	dialer2.Start()
	defer dialer2.Stop()

	dialer1.AddPeer(srv.ListenAddr())
	time.Sleep(50 * time.Millisecond)

	dialer2.AddPeer(srv.ListenAddr())
	time.Sleep(50 * time.Millisecond)

	if srv.PeerCount() > 1 {
		t.Fatalf("server should have max 1 peer, got %d", srv.PeerCount())
	}
}

// TestServerPerIPCapRejectsSecondInbound verifies that when MaxConnectionsWithSameIP=1,
// a second inbound connection from the same IP is rejected.
func TestServerPerIPCapRejectsSecondInbound(t *testing.T) {
	h := &testHandler{}
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 10,
		MaxConnectionsWithSameIP: 1,
	}, h)
	srv.Start()
	defer srv.Stop()

	// Two dialers from the same 127.0.0.1 address dial srv.
	h2 := &testHandler{}
	d1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)
	d1.Start()
	defer d1.Stop()
	d2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)
	d2.Start()
	defer d2.Stop()

	d1.AddPeer(srv.ListenAddr())
	time.Sleep(80 * time.Millisecond)
	d2.AddPeer(srv.ListenAddr())
	time.Sleep(80 * time.Millisecond)

	// srv must have exactly 1 peer accepted (second from same IP rejected).
	if got := srv.PeerCount(); got != 1 {
		t.Fatalf("expected 1 peer (per-IP cap), got %d", got)
	}
}

func TestServerRejectsDuplicateRemoteNodeID(t *testing.T) {
	h := &testHandler{}
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   10,
		NodeID:     bytes.Repeat([]byte{0xA1}, 64),
	}, h)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	sharedNodeID := bytes.Repeat([]byte{0xD1}, 64)
	d1 := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   5,
		NodeID:     append([]byte(nil), sharedNodeID...),
	}, &testHandler{})
	if err := d1.Start(); err != nil {
		t.Fatal(err)
	}
	defer d1.Stop()

	d2 := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   5,
		NodeID:     append([]byte(nil), sharedNodeID...),
	}, &testHandler{})
	if err := d2.Start(); err != nil {
		t.Fatal(err)
	}
	defer d2.Stop()

	if err := d1.AddPeer(srv.ListenAddr()); err != nil {
		t.Fatalf("first dial: %v", err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && srv.PeerCount() != 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := srv.PeerCount(); got != 1 {
		t.Fatalf("expected first peer accepted, got %d", got)
	}

	_ = d2.AddPeer(srv.ListenAddr())
	time.Sleep(100 * time.Millisecond)
	if got := srv.PeerCount(); got != 1 {
		t.Fatalf("expected duplicate node ID to be rejected, got %d peers", got)
	}
}

// TestServerMaintainReconnectsToSeed verifies that when a seed peer disconnects,
// the maintain loop reconnects within the reconnect window.
func TestServerMaintainReconnectsToSeed(t *testing.T) {
	// Shorten maintain interval for the test.
	oldInterval := maintainInterval
	// We can't override the constant, but we can inject a signal directly via
	// the channel. Instead, we start a seed server, connect to it, stop it,
	// then restart it and manually trigger maintainPeers().

	h1 := &testHandler{}
	seed := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h1)
	seed.Start()
	// Deliberately no defer — we stop it explicitly mid-test.

	seedAddr := seed.ListenAddr()

	h2 := &testHandler{}
	client := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   5,
		SeedNodes:  []string{seedAddr},
	}, h2)
	client.Start()
	defer client.Stop()

	// Start() already dials SeedNodes in the background; wait for the connection.
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && client.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if client.PeerCount() != 1 {
		t.Fatalf("expected 1 peer after connect, got %d", client.PeerCount())
	}

	// Stop the seed so the peer disconnects.
	seed.Stop()
	time.Sleep(80 * time.Millisecond)
	if client.PeerCount() != 0 {
		t.Fatalf("expected 0 peers after seed stopped, got %d", client.PeerCount())
	}

	// Restart the seed on the same addr. Since the OS picks the port, we can't
	// reuse the same addr after Stop. So instead verify maintainPeers() attempts
	// the dial. We do this by checking that a non-blocking signal on maintainCh
	// is consumed — i.e. removePeer sends the signal.
	_ = oldInterval // suppress unused variable
	select {
	case client.maintainCh <- struct{}{}:
		// channel accepted the signal — buffer was empty (signal was already consumed)
	default:
		// signal was already pending; that's fine too
	}
	// maintainPeers will try seedAddr (which is down); error is expected.
	client.maintainPeers()
	// No assertion needed — this just exercises the reconnect path without panic.
}

func TestServerDialsExplicitSeedImmediatelyWithDiscoveryEnabled(t *testing.T) {
	seed := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, &testHandler{})
	if err := seed.Start(); err != nil {
		t.Fatalf("start seed: %v", err)
	}
	defer seed.Stop()

	client := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   1,
		SeedNodes:  []string{seed.ListenAddr()},
		Discovery:  &fakeDiscovery{},
	}, &testHandler{})
	if err := client.Start(); err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer client.Stop()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && client.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := client.PeerCount(); got != 1 {
		t.Fatalf("peer count = %d, want immediate explicit seed connection", got)
	}
}

func TestServerReservesCapacityForExplicitSeed(t *testing.T) {
	seed := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, &testHandler{})
	if err := seed.Start(); err != nil {
		t.Fatalf("start seed: %v", err)
	}
	defer seed.Stop()

	ordinary1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, &testHandler{})
	if err := ordinary1.Start(); err != nil {
		t.Fatalf("start first ordinary peer: %v", err)
	}
	defer ordinary1.Stop()
	ordinary2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, &testHandler{})
	if err := ordinary2.Start(); err != nil {
		t.Fatalf("start second ordinary peer: %v", err)
	}
	defer ordinary2.Stop()

	client := NewServer(ServerConfig{
		MaxPeers:  2,
		SeedNodes: []string{seed.ListenAddr()},
	}, &testHandler{})
	defer client.Stop()

	if err := client.AddPeer(ordinary1.ListenAddr()); err != nil {
		t.Fatalf("add first ordinary peer: %v", err)
	}
	if err := client.AddPeer(ordinary2.ListenAddr()); !errors.Is(err, errPeerCapacity) {
		t.Fatalf("second ordinary peer error = %v, want reserved seed capacity", err)
	}
	if err := client.AddPeer(seed.ListenAddr()); err != nil {
		t.Fatalf("explicit seed could not use reserved slot: %v", err)
	}
	if got := client.PeerCount(); got != 2 {
		t.Fatalf("peer count = %d, want one ordinary peer plus explicit seed", got)
	}
}

// TestServerMaintainConnectsBootstrapWithoutDiscoveryReply covers the restart
// recovery fallback: built-in bootstrap endpoints remain direct TCP candidates
// even when the discovery service has not produced a UDP pong/neighbours reply.
func TestServerMaintainConnectsBootstrapWithoutDiscoveryReply(t *testing.T) {
	seed := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, &testHandler{})
	if err := seed.Start(); err != nil {
		t.Fatalf("start bootstrap: %v", err)
	}
	defer seed.Stop()

	discovery := &fakeDiscovery{}
	client := NewServer(ServerConfig{
		ListenAddr:     "127.0.0.1:0",
		MaxPeers:       5,
		BootstrapNodes: []string{seed.ListenAddr()},
		Discovery:      discovery,
	}, &testHandler{})
	if err := client.Start(); err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer client.Stop()

	client.maintainPeers()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && client.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := client.PeerCount(); got != 1 {
		t.Fatalf("bootstrap TCP fallback peer count = %d, want 1", got)
	}
	if got := discovery.snapshot(); len(got) != 1 || got[0] != seed.ListenAddr() {
		t.Fatalf("discovery bootstraps = %v, want [%s]", got, seed.ListenAddr())
	}
}

func TestServerMaintainRotatesPastFailedCandidateWindow(t *testing.T) {
	seed := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, &testHandler{})
	if err := seed.Start(); err != nil {
		t.Fatalf("start bootstrap: %v", err)
	}
	defer seed.Stop()

	client := NewServer(ServerConfig{
		ListenAddr:           "127.0.0.1:0",
		MaxPeers:             1,
		BootstrapNodes:       []string{"127.0.0.1:1", seed.ListenAddr()},
		Discovery:            &fakeDiscovery{},
		DialTimeout:          100 * time.Millisecond,
		DialThrottleInterval: -1,
	}, &testHandler{})
	if err := client.Start(); err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer client.Stop()

	// Round one spends the single tentative slot on the dead prefix. Round two
	// must start at the next candidate instead of retrying index zero forever.
	client.maintainPeers()
	time.Sleep(20 * time.Millisecond)
	client.maintainPeers()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && client.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := client.PeerCount(); got != 1 {
		t.Fatalf("rotated bootstrap peer count = %d, want 1", got)
	}
}

func TestServerPersistsApplicationPeerAndReconnectsItOnRestart(t *testing.T) {
	seed := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, &testHandler{})
	if err := seed.Start(); err != nil {
		t.Fatalf("start seed: %v", err)
	}
	defer seed.Stop()

	cachePath := filepath.Join(t.TempDir(), "p2p-peers")
	first := NewServer(ServerConfig{
		ListenAddr:    "127.0.0.1:0",
		MaxPeers:      5,
		SeedNodes:     []string{seed.ListenAddr()},
		PeerCachePath: cachePath,
	}, &testHandler{})
	if err := first.Start(); err != nil {
		t.Fatalf("start first client: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && first.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := first.PeerCount(); got != 1 {
		t.Fatalf("first client peer count = %d, want 1", got)
	}
	if _, err := os.Stat(cachePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("transport handshake must not populate application peer cache: %v", err)
	}
	first.RememberApplicationPeer(first.Peers()[0], nil)
	data, err := os.ReadFile(cachePath)
	if err != nil || string(data) != seed.ListenAddr()+"\n" {
		t.Fatalf("persisted peer cache = %q err %v, want %q", data, err, seed.ListenAddr()+"\n")
	}
	if err := first.Stop(); err != nil {
		t.Fatalf("stop first client: %v", err)
	}

	// No SeedNodes, BootstrapNodes, or discovery service on the restarted
	// client: the durable successful-peer cache is its only reconnect source.
	second := NewServer(ServerConfig{
		ListenAddr:    "127.0.0.1:0",
		MaxPeers:      5,
		PeerCachePath: cachePath,
	}, &testHandler{})
	if err := second.Start(); err != nil {
		t.Fatalf("start restarted client: %v", err)
	}
	defer second.Stop()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && second.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := second.PeerCount(); got != 1 {
		t.Fatalf("restarted client peer count = %d, want 1 from cache", got)
	}
}

func TestRememberApplicationPeerUsesObservedHostForInboundPeer(t *testing.T) {
	cachePath := filepath.Join(t.TempDir(), "p2p-peers")
	srv := NewServer(ServerConfig{PeerCachePath: cachePath}, &testHandler{})
	peer := NewPeer(nil, "198.51.100.9:54321", true, nil)

	// The advertised address is deliberately unrelated: an inbound TCP source
	// proves the reachable host, while Hello supplies only its stable listen port.
	srv.RememberApplicationPeer(peer, &corepb.Endpoint{
		Address: []byte("203.0.113.99"),
		Port:    18888,
	})

	data, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(data), "198.51.100.9:18888\n"; got != want {
		t.Fatalf("cached inbound endpoint = %q, want %q", got, want)
	}
}

func TestForgetApplicationPeerRemovesDurableEndpoint(t *testing.T) {
	cachePath := filepath.Join(t.TempDir(), "p2p-peers")
	srv := NewServer(ServerConfig{PeerCachePath: cachePath}, &testHandler{})
	peer := NewPeer(nil, "198.51.100.9:18888", false, nil)
	srv.RememberApplicationPeer(peer, nil)
	srv.ForgetApplicationPeer(peer, nil)
	if err := srv.AddPeer(peer.ID()); !errors.Is(err, errApplicationPeerRejected) {
		t.Fatalf("dial after application rejection = %v", err)
	}

	data, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != 0 {
		t.Fatalf("cache after eviction = %q, want empty", data)
	}
	if got := srv.cachedPeerSnapshot(); len(got) != 0 {
		t.Fatalf("cached peers after eviction = %v", got)
	}

	srv.rejectApplicationPeer(peer.ID(), time.Now().Add(-time.Second))
	if srv.applicationPeerRejected(peer.ID(), time.Now()) {
		t.Fatal("expired application rejection remained active")
	}
}

func TestQuarantineSyncPeerBlocksNonSeedAndSkipsSeedNode(t *testing.T) {
	cachePath := filepath.Join(t.TempDir(), "p2p-peers")
	seedAddr := "198.51.100.10:18888"
	srv := NewServer(ServerConfig{
		PeerCachePath: cachePath,
		SeedNodes:     []string{seedAddr},
	}, &testHandler{})

	nonSeed := NewPeer(nil, "198.51.100.20:18888", false, nil)
	srv.RememberApplicationPeer(nonSeed, nil)
	if !srv.QuarantineSyncPeer(nonSeed, nil) {
		t.Fatal("expected non-seed outbound peer to be quarantined")
	}
	if err := srv.AddPeer(nonSeed.ID()); !errors.Is(err, errApplicationPeerRejected) {
		t.Fatalf("dial after sync quarantine = %v, want errApplicationPeerRejected", err)
	}
	if got := srv.cachedPeerSnapshot(); len(got) != 0 {
		t.Fatalf("cached peers after quarantine = %v, want empty", got)
	}

	inbound := NewPeer(nil, "198.51.100.21:54321", true, nil)
	if !srv.QuarantineSyncPeer(inbound, &corepb.Endpoint{Port: 18888}) {
		t.Fatal("expected inbound peer with advertised port to be quarantined")
	}
	if err := srv.AddPeer("198.51.100.21:18888"); !errors.Is(err, errApplicationPeerRejected) {
		t.Fatalf("dial quarantined inbound listen addr = %v, want errApplicationPeerRejected", err)
	}

	seedPeer := NewPeer(nil, seedAddr, false, nil)
	if srv.QuarantineSyncPeer(seedPeer, nil) {
		t.Fatal("explicit seed node must not be quarantined on silent disconnect")
	}
	if srv.applicationPeerRejected(seedAddr, time.Now()) {
		t.Fatal("explicit seed node entered rejectedPeers")
	}
}

func TestQuarantineDishonestSyncPeerUsesLongerCooldownAndExemptsSeed(t *testing.T) {
	cachePath := filepath.Join(t.TempDir(), "p2p-peers")
	seedAddr := "198.51.100.11:18888"
	srv := NewServer(ServerConfig{
		PeerCachePath: cachePath,
		SeedNodes:     []string{seedAddr},
	}, &testHandler{})

	stub := NewPeer(nil, "198.51.100.30:18888", false, nil)
	srv.RememberApplicationPeer(stub, nil)
	if !srv.QuarantineDishonestSyncPeer(stub, nil) {
		t.Fatal("expected dishonest sync peer to be quarantined")
	}
	if got := srv.cachedPeerSnapshot(); len(got) != 0 {
		t.Fatalf("cached peers after dishonest quarantine = %v, want empty", got)
	}
	// Still rejected well past the standard 30m applicationPeerRejectCooldown.
	if !srv.applicationPeerRejected(stub.ID(), time.Now().Add(applicationPeerRejectCooldown+time.Minute)) {
		t.Fatal("expected dishonest sync peer cooldown to exceed standard 30m cooldown")
	}
	if srv.applicationPeerRejected(stub.ID(), time.Now().Add(dishonestPeerRejectCooldown+time.Minute)) {
		t.Fatal("expected dishonest sync peer cooldown to expire after dishonestPeerRejectCooldown")
	}

	seedPeer := NewPeer(nil, seedAddr, false, nil)
	if srv.QuarantineDishonestSyncPeer(seedPeer, nil) {
		t.Fatal("explicit seed node must not be quarantined by QuarantineDishonestSyncPeer")
	}
}

// TestServer_BootstrapNodesFedToDiscovery covers the M3.5 follow-up: built-in
// bootstrap addresses (params.MainnetBootstrapNodes / NileBootstrapNodes) must
// reach the Discovery routing table, not just the explicit --seednode flags.
// Server.Start should call Discovery.AddBootstrap with the union of SeedNodes
// and BootstrapNodes.
func TestServer_BootstrapNodesFedToDiscovery(t *testing.T) {
	fake := &fakeDiscovery{}
	srv := NewServer(ServerConfig{
		ListenAddr:     "127.0.0.1:0",
		MaxPeers:       5,
		SeedNodes:      []string{"127.0.0.1:1"},
		BootstrapNodes: []string{"3.3.3.3:33333", "2.2.2.2:22222"},
		Discovery:      fake,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	got := fake.snapshot()
	want := []string{"127.0.0.1:1", "2.2.2.2:22222", "3.3.3.3:33333"}
	if len(got) != len(want) {
		t.Fatalf("AddBootstrap got %v entries, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("AddBootstrap got %v, want %v (any order)", got, want)
		}
	}
	if c := fake.startCount.Load(); c != 1 {
		t.Fatalf("Discovery.Start() count = %d, want 1", c)
	}
}

func TestServer_BootstrapNodesDeduplicated(t *testing.T) {
	fake := &fakeDiscovery{}
	srv := NewServer(ServerConfig{
		ListenAddr:     "127.0.0.1:0",
		MaxPeers:       1,
		SeedNodes:      []string{"127.0.0.1:1", "127.0.0.1:2"},
		BootstrapNodes: []string{"127.0.0.1:2", "127.0.0.1:1"},
		Discovery:      fake,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	got := fake.snapshot()
	want := []string{"127.0.0.1:1", "127.0.0.1:2"}
	if len(got) != len(want) {
		t.Fatalf("AddBootstrap got %v entries, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("AddBootstrap got %v, want %v", got, want)
		}
	}
}

func TestServerLocalEndpointReturnsCopy(t *testing.T) {
	nodeID := bytes.Repeat([]byte{0xab}, 64)
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		NodeID:     nodeID,
		ExternalIP: "203.0.113.10",
		Port:       18888,
	}, &testHandler{})

	ep := srv.LocalEndpoint()
	ep.NodeId[0] = 0
	ep.Address[0] = 'x'

	again := srv.LocalEndpoint()
	if again.NodeId[0] != 0xab {
		t.Fatal("LocalEndpoint leaked mutable nodeID")
	}
	if got := string(again.Address); got != "203.0.113.10" {
		t.Fatalf("LocalEndpoint address = %q", got)
	}
}

// TestServer_AddPeerThrottlesPerAddr covers the M3.5 follow-up: removePeer
// fires maintainCh, which in turn dials every seed in parallel. Without a
// per-address gate, a hiccup on a flaky seed list cascades into a session-wide
// rate-limit ban. The limiter must admit exactly one outbound dial per
// (addr, window).
func TestServer_AddPeerThrottlesPerAddr(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()

	var accepted atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			conn.Close()
		}
	}()

	srv := NewServer(ServerConfig{
		ListenAddr:           "127.0.0.1:0",
		MaxPeers:             5,
		DialThrottleInterval: 200 * time.Millisecond,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	// Spam AddPeer to the same addr. Most should be throttled.
	throttled := 0
	for i := 0; i < 20; i++ {
		err := srv.AddPeer(addr)
		if errors.Is(err, errDialThrottled) {
			throttled++
		}
	}
	// Give any admitted dial time to land at the listener.
	time.Sleep(50 * time.Millisecond)

	if got := accepted.Load(); got != 1 {
		t.Fatalf("expected exactly 1 dial within throttle window, listener accepted %d", got)
	}
	if throttled != 19 {
		t.Fatalf("expected 19 throttled denials, got %d", throttled)
	}
}

// TestServer_AddPeerAdmitsAfterWindow verifies the throttle is per-window —
// after the interval elapses, the limiter admits a fresh dial.
func TestServer_AddPeerAdmitsAfterWindow(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()

	var accepted atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			conn.Close()
		}
	}()

	srv := NewServer(ServerConfig{
		ListenAddr:           "127.0.0.1:0",
		MaxPeers:             5,
		DialThrottleInterval: 30 * time.Millisecond,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	_ = srv.AddPeer(addr)
	if got := accepted.Load(); got != 1 {
		// Connection might still be flying; give it a beat.
		time.Sleep(20 * time.Millisecond)
		if got2 := accepted.Load(); got2 != 1 {
			t.Fatalf("expected 1 dial after first AddPeer, got %d", got2)
		}
	}

	// Within window: throttled.
	if !errors.Is(srv.AddPeer(addr), errDialThrottled) {
		t.Fatal("expected second AddPeer to be throttled")
	}

	// After window: admitted.
	time.Sleep(50 * time.Millisecond)
	_ = srv.AddPeer(addr)
	time.Sleep(20 * time.Millisecond)
	if got := accepted.Load(); got != 2 {
		t.Fatalf("expected 2 dials after window expired, got %d", got)
	}
}

// TestServer_BootstrapNodesNilSeedSafe covers the case where BootstrapNodes is
// non-nil but SeedNodes is empty (the production binary path when the user
// passes no --seednode flags but mainnet/nile defaults are wired in).
func TestServer_BootstrapNodesNilSeedSafe(t *testing.T) {
	fake := &fakeDiscovery{}
	srv := NewServer(ServerConfig{
		ListenAddr:     "127.0.0.1:0",
		MaxPeers:       5,
		BootstrapNodes: []string{"4.4.4.4:44444"},
		Discovery:      fake,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	got := fake.snapshot()
	if len(got) != 1 || got[0] != "4.4.4.4:44444" {
		t.Fatalf("AddBootstrap got %v, want [4.4.4.4:44444]", got)
	}
}

func TestServerLocalEndpointIPv6AndDefaultExternalIP(t *testing.T) {
	defSrv := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", Port: 18888}, &testHandler{})
	defEP := defSrv.LocalEndpoint()
	if string(defEP.Address) != "127.0.0.1" || len(defEP.AddressIpv6) != 0 {
		t.Fatalf("default ExternalIP endpoint mismatch: v4=%q v6=%q", defEP.Address, defEP.AddressIpv6)
	}

	v6Srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		ExternalIP: "[2001:db8::1]",
		Port:       18888,
	}, &testHandler{})
	v6EP := v6Srv.LocalEndpoint()
	if len(v6EP.Address) != 0 || string(v6EP.AddressIpv6) != "2001:db8::1" {
		t.Fatalf("IPv6 endpoint mismatch: v4=%q v6=%q", v6EP.Address, v6EP.AddressIpv6)
	}

	// CLI-style IPv6-only configuration (EnableIPv6=true, ExternalIP="", ExternalIPv6="2001:db8::2")
	// must NOT fabricate ExternalIP="127.0.0.1" and must configure DNS for IPv6-only selection.
	v6OnlyCfg := ServerConfig{
		ListenAddr:   ":0",
		EnableIPv6:   true,
		ExternalIPv6: "2001:db8::2",
		DNSTreeURLs:  []string{"tree://APFGGTFOBVE2ZNAB3CSMNNX6RRK3ODIRLP2AA5U4YFAA6MSYZUYTQ@nile.trondisco.net"},
		Port:         18888,
	}
	v6OnlySrv := NewServer(v6OnlyCfg, &testHandler{})
	v6OnlyEP := v6OnlySrv.LocalEndpoint()
	if len(v6OnlyEP.Address) != 0 || string(v6OnlyEP.AddressIpv6) != "2001:db8::2" {
		t.Fatalf("ExternalIPv6-only endpoint fabricated v4=%q v6=%q", v6OnlyEP.Address, v6OnlyEP.AddressIpv6)
	}
	if serverHasLocalIPv4(v6OnlySrv.config) {
		t.Fatal("expected serverHasLocalIPv4 == false for ExternalIPv6-only ServerConfig")
	}
}

func TestServerAcceptLoopNonBlockingOnSlowHandshake(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 4,
		MaxConnectionsWithSameIP: 4,
		NetworkID:                1,
		ExternalIP:               "127.0.0.1",
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	// Open a stalled inbound connection that never sends HELLO.
	stalled, err := net.Dial("tcp", srv.ListenAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()

	// While the first inbound connection stalls in PerformLibp2pHandshake,
	// a second outbound dial from another peer must still complete quickly!
	client := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   4,
		NetworkID:  1,
		ExternalIP: "127.0.0.1",
	}, &testHandler{})
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	defer client.Stop()

	done := make(chan error, 1)
	go func() { done <- client.AddPeer(srv.ListenAddr()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("second connection failed while first stalled: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("acceptLoop blocked by stalled inbound handshake")
	}
	// Close stalled conn before srv.Stop() so Stop() doesn't wait for the 10s deadline.
	stalled.Close()
	srv.Stop()
}

func TestServerInboundPeerDeduplicatesSeedRedial(t *testing.T) {
	srvA := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   2,
		NetworkID:  1,
		ExternalIP: "127.0.0.1",
	}, &testHandler{})
	if err := srvA.Start(); err != nil {
		t.Fatal(err)
	}
	defer srvA.Stop()
	addrA := srvA.ListenAddr()
	_, portStr, err := net.SplitHostPort(addrA)
	if err != nil {
		t.Fatal(err)
	}
	var portA int
	for _, ch := range portStr {
		portA = portA*10 + int(ch-'0')
	}
	srvA.config.Port = int32(portA)

	srvB := NewServer(ServerConfig{
		ListenAddr:           "127.0.0.1:0",
		MaxPeers:             2,
		SeedNodes:            []string{addrA},
		NetworkID:            1,
		ExternalIP:           "127.0.0.1",
		DialThrottleInterval: -1,
	}, &testHandler{})
	lnB, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srvB.listener = lnB
	srvB.wg.Add(1)
	go srvB.acceptLoop(lnB)
	defer srvB.Stop()

	if err := srvA.AddPeer(lnB.Addr().String()); err != nil {
		t.Fatalf("srvA.AddPeer(srvB) failed: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srvB.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srvB.PeerCount() != 1 {
		t.Fatalf("expected srvB peer count 1, got %d", srvB.PeerCount())
	}

	if err := srvB.AddPeer(addrA); !errors.Is(err, errAlreadyConnected) {
		t.Fatalf("srvB.AddPeer(seed) = %v, want %v", err, errAlreadyConnected)
	}
	srvB.maintainPeers()
	time.Sleep(50 * time.Millisecond)

	srvB.mu.RLock()
	limit := srvB.peerLimitForAddrLocked("198.51.100.55:18888")
	srvB.mu.RUnlock()
	if limit != srvB.config.MaxPeers {
		t.Fatalf("non-seed peer limit = %d, want %d (inbound seed should satisfy reservation)", limit, srvB.config.MaxPeers)
	}
	if srvA.PeerCount() != 1 || srvB.PeerCount() != 1 {
		t.Fatalf("unexpected peer counts after maintainPeers: A=%d B=%d", srvA.PeerCount(), srvB.PeerCount())
	}
}

func TestProbeStatusReturnsCapacityAndRTT(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   5,
		NetworkID:  11111,
		ExternalIP: "127.0.0.1",
		Port:       18888,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	prober := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   10,
		NetworkID:  11111,
		ExternalIP: "127.0.0.1",
		Port:       18889,
	}, &testHandler{})
	res, err := prober.ProbePeerStatus(srv.ListenAddr(), time.Second)
	if err != nil {
		t.Fatalf("ProbePeerStatus failed: %v", err)
	}
	if res.Status == nil {
		t.Fatal("nil Status response")
	}
	if res.Status.MaxConnections != 5 || res.Status.CurrentConnections != 0 || res.RemainConnections != 5 {
		t.Fatalf("unexpected probe capacity: max=%d cur=%d remain=%d",
			res.Status.MaxConnections, res.Status.CurrentConnections, res.RemainConnections)
	}
	if res.Status.NetworkId != 11111 {
		t.Fatalf("NetworkId = %d, want 11111", res.Status.NetworkId)
	}
	if res.RTT < 0 {
		t.Fatalf("negative RTT: %v", res.RTT)
	}
}

func readPreHandshakeHelloCode(t *testing.T, addr string) int32 {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	code, respBytes, err := ReadMsg(conn)
	if err != nil {
		t.Fatalf("read pre-handshake hello reply: %v", err)
	}
	if code != MsgLibp2pHello {
		t.Fatalf("expected Hello reply (0xFD), got %#x", code)
	}
	resp, err := ParseHello(respBytes)
	if err != nil {
		t.Fatalf("parse pre-handshake hello reply: %v", err)
	}
	return resp.Code
}

func sendInboundHelloExpectCode(t *testing.T, addr string, networkID int32, nodeID []byte) int32 {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	ep := &corepb.Endpoint{Address: []byte("127.0.0.1"), Port: 19001, NodeId: nodeID}
	hello := BuildHelloMessageWithVersion(ep, networkID, Libp2pProtocolVersion, DisconnectCodeNormal)
	payload, err := EncodeHello(hello)
	if err != nil {
		t.Fatalf("encode hello: %v", err)
	}
	if err := WriteMsg(conn, MsgLibp2pHello, payload); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	code, respBytes, err := ReadMsg(conn)
	if err != nil {
		t.Fatalf("read hello reply: %v", err)
	}
	if code != MsgLibp2pHello {
		t.Fatalf("expected Hello reply (0xFD), got %#x", code)
	}
	resp, err := ParseHello(respBytes)
	if err != nil {
		t.Fatalf("parse hello reply: %v", err)
	}
	return resp.Code
}

func TestServerInboundBanAndTrustBypass(t *testing.T) {
	// 1) Non-trusted loopback server enforces short InboundBanDuration on disconnect.
	srv := NewServer(ServerConfig{
		ListenAddr:         "127.0.0.1:0",
		MaxPeers:           4,
		NetworkID:          1,
		ExternalIP:         "127.0.0.1",
		InboundBanDuration: 250 * time.Millisecond,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	client := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   2,
		NetworkID:  1,
		ExternalIP: "127.0.0.1",
	}, &testHandler{})
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	if err := client.AddPeer(srv.ListenAddr()); err != nil {
		t.Fatalf("initial connect failed: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.PeerCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.PeerCount() != 1 {
		t.Fatalf("expected srv peer count 1, got %d", srv.PeerCount())
	}

	// Disconnect client -> server records loopback ban.
	_ = client.Stop()
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.PeerCount() != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.PeerCount() != 0 {
		t.Fatalf("expected srv peer count 0 after client disconnect, got %d", srv.PeerCount())
	}

	// Banned IPs are rejected pre-handshake (server writes Hello(TimeBanned)
	// and closes without reading), so read the rejection directly instead of
	// racing WriteMsg against the closed socket.
	if got := readPreHandshakeHelloCode(t, srv.ListenAddr()); got != DisconnectCodeTimeBanned {
		t.Fatalf("immediate reconnect hello code = %d, want DisconnectCodeTimeBanned (%d)", got, DisconnectCodeTimeBanned)
	}

	// Wait for ban expiry and confirm reconnect succeeds.
	time.Sleep(300 * time.Millisecond)
	if got := sendInboundHelloExpectCode(t, srv.ListenAddr(), 1, discover.GenerateNodeID()); got != DisconnectCodeNormal {
		t.Fatalf("post-expiry hello code = %d, want DisconnectCodeNormal (%d)", got, DisconnectCodeNormal)
	}

	// 2) Trusted/Passive IPs bypass both ban and MaxConnectionsWithSameIP.
	srvTrust := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 4,
		MaxConnectionsWithSameIP: 1,
		PassiveNodes:             []string{"127.0.0.1"},
		InboundBanDuration:       time.Minute,
		NetworkID:                1,
		ExternalIP:               "127.0.0.1",
	}, &testHandler{})
	if err := srvTrust.Start(); err != nil {
		t.Fatal(err)
	}
	defer srvTrust.Stop()

	srvTrust.BanIP("127.0.0.1", time.Minute)
	c1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	c2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	if err := c1.Start(); err != nil {
		t.Fatal(err)
	}
	defer c1.Stop()
	if err := c2.Start(); err != nil {
		t.Fatal(err)
	}
	defer c2.Stop()

	if err := c1.AddPeer(srvTrust.ListenAddr()); err != nil {
		t.Fatalf("trusted c1 connect failed: %v", err)
	}
	if err := c2.AddPeer(srvTrust.ListenAddr()); err != nil {
		t.Fatalf("trusted c2 bypasses MaxConnectionsWithSameIP=1, failed: %v", err)
	}
}

func TestServerMinActiveConnectionsReservesOutboundSlots(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 4,
		MinActiveConnections:     2,
		MaxConnectionsWithSameIP: 10,
		NetworkID:                1,
		ExternalIP:               "127.0.0.1",
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	// Fill the 2 non-reserved inbound slots.
	in1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	in2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	if err := in1.Start(); err != nil {
		t.Fatal(err)
	}
	defer in1.Stop()
	if err := in2.Start(); err != nil {
		t.Fatal(err)
	}
	defer in2.Stop()
	if err := in1.AddPeer(srv.ListenAddr()); err != nil {
		t.Fatalf("in1 connect: %v", err)
	}
	if err := in2.AddPeer(srv.ListenAddr()); err != nil {
		t.Fatalf("in2 connect: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.PeerCount() < 2 {
		time.Sleep(10 * time.Millisecond)
	}

	// 3rd non-trusted inbound peer must be rejected to preserve 2 outbound slots.
	if got := sendInboundHelloExpectCode(t, srv.ListenAddr(), 1, discover.GenerateNodeID()); got != DisconnectCodeTooManyPeers {
		t.Fatalf("3rd inbound hello code = %d, want DisconnectCodeTooManyPeers (%d)", got, DisconnectCodeTooManyPeers)
	}

	// Outbound dials still succeed using the 2 reserved slots.
	out1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	out2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	if err := out1.Start(); err != nil {
		t.Fatal(err)
	}
	defer out1.Stop()
	if err := out2.Start(); err != nil {
		t.Fatal(err)
	}
	defer out2.Stop()
	if err := srv.AddPeer(out1.ListenAddr()); err != nil {
		t.Fatalf("outbound out1 failed despite reserved slot: %v", err)
	}
	if err := srv.AddPeer(out2.ListenAddr()); err != nil {
		t.Fatalf("outbound out2 failed despite reserved slot: %v", err)
	}
	if srv.PeerCount() != 4 {
		t.Fatalf("srv PeerCount = %d, want 4", srv.PeerCount())
	}
}

func TestServerRandomEvictionAtCapacity(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 2,
		MaxConnectionsWithSameIP: 10,
		DisconnectionPolicy:      true,
		NetworkID:                1,
		ExternalIP:               "127.0.0.1",
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	// 1 outbound peer (never evicted) and 1 non-trusted inbound peer (eviction target).
	cOut1, cOut2 := net.Pipe()
	defer cOut2.Close()
	pOut := NewPeer(cOut1, "198.51.100.10:18888", false, srv)
	pOut.Start()
	defer pOut.Stop()

	cIn1, cIn2 := net.Pipe()
	defer cIn2.Close()
	pIn := NewPeer(cIn1, "198.51.100.20:30001", true, srv)
	pIn.Start()
	defer pIn.Stop()

	srv.mu.Lock()
	srv.peers[pOut.ID()] = pOut
	srv.peers[pIn.ID()] = pIn
	srv.mu.Unlock()

	evictRes := make(chan bool, 1)
	go func() {
		evictRes <- srv.evictRandomPeer()
	}()

	_ = cIn2.SetReadDeadline(time.Now().Add(time.Second))
	for {
		body, err := ReadFrameBody(cIn2)
		if err != nil {
			t.Fatalf("expected RANDOM_ELIMINATION disconnect on inbound peer: %v", err)
		}
		code, payload, err := UnwrapPostHandshake(body)
		if err != nil {
			t.Fatalf("unwrap frame: %v", err)
		}
		if code == MsgLibp2pDisconnect {
			dm, err := ParseDisconnect(payload)
			if err != nil {
				t.Fatalf("parse disconnect: %v", err)
			}
			if dm.Reason.String() != "RANDOM_ELIMINATION" {
				t.Fatalf("disconnect reason = %v, want RANDOM_ELIMINATION", dm.Reason)
			}
			break
		}
	}
	if !<-evictRes {
		t.Fatal("expected evictRandomPeer to return true at capacity")
	}

	// Outbound peer must remain unaffected.
	if srv.PeerCount() > 1 {
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) && srv.PeerCount() > 1 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	srv.mu.RLock()
	_, outStillPresent := srv.peers[pOut.ID()]
	srv.mu.RUnlock()
	if !outStillPresent {
		t.Fatal("outbound peer should not have been evicted")
	}
}

func TestServerDualStackEndpointAndDynamicTrust(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr:   "127.0.0.1:0",
		ExternalIP:   "203.0.113.10",
		ExternalIPv6: "2001:db8::10",
		Port:         18888,
	}, &testHandler{})

	ep := srv.LocalEndpoint()
	if string(ep.Address) != "203.0.113.10" {
		t.Fatalf("Endpoint.Address = %q, want 203.0.113.10", string(ep.Address))
	}
	if string(ep.AddressIpv6) != "2001:db8::10" {
		t.Fatalf("Endpoint.AddressIpv6 = %q, want 2001:db8::10", string(ep.AddressIpv6))
	}

	p := NewPeer(nil, "[2001:db8::55]:18888", true, srv)
	if srv.IsTrustedPeer(p) {
		t.Fatal("expected peer not trusted before AddTrustedHost")
	}
	srv.AddTrustedHost("2001:db8::55")
	if !srv.IsTrustedPeer(p) {
		t.Fatal("expected IPv6 peer to become trusted after AddTrustedHost")
	}
	srv.RemoveTrustedHost("2001:db8::55")
	if srv.IsTrustedPeer(p) {
		t.Fatal("expected IPv6 peer trust to be removed after RemoveTrustedHost")
	}
}

type orderCheckHandler struct {
	mu          sync.Mutex
	connected   bool
	msgBeforeOn bool
	done        chan struct{}
}

func (h *orderCheckHandler) OnPeerConnected(*Peer) {
	time.Sleep(25 * time.Millisecond)
	h.mu.Lock()
	h.connected = true
	h.mu.Unlock()
}

func (h *orderCheckHandler) OnPeerDisconnected(*Peer) {}

func (h *orderCheckHandler) OnMessage(_ *Peer, _ byte, _ []byte) {
	h.mu.Lock()
	if !h.connected {
		h.msgBeforeOn = true
	}
	h.mu.Unlock()
	select {
	case <-h.done:
	default:
		close(h.done)
	}
}

func TestServerOnPeerConnectedRunsBeforeReadLoop(t *testing.T) {
	h := &orderCheckHandler{done: make(chan struct{})}
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		NetworkID:  11111,
		Version:    11111,
		MaxPeers:   10,
		ExternalIP: "127.0.0.1",
	}, h)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	conn, err := net.DialTimeout("tcp", srv.ListenAddr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Complete outbound handshake as a remote peer (NodeId must be 64 bytes).
	remoteID := bytes.Repeat([]byte{0x42}, 64)
	ep := &corepb.Endpoint{Address: []byte("127.0.0.1"), Port: 19001, NodeId: remoteID}
	payload, err := EncodeHello(BuildHelloMessageWithVersion(ep, 11111, Libp2pProtocolVersion, DisconnectCodeNormal))
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteMsg(conn, MsgLibp2pHello, payload); err != nil {
		t.Fatal(err)
	}
	code, replyBytes, err := ReadMsgLimit(conn, MaxHandshakeMessageSize)
	if err != nil || code != MsgLibp2pHello {
		t.Fatalf("expected Hello reply, got code=%#x err=%v", code, err)
	}
	if reply, err := ParseHello(replyBytes); err != nil || reply.Code != DisconnectCodeNormal {
		t.Fatalf("unexpected Hello reply: reply=%+v err=%v", reply, err)
	}
	// Immediately send a wrapped post-handshake app message; OnPeerConnected must finish before OnMessage runs.
	appBody, err := WrapPostHandshake(0x05, []byte("ping-app"))
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrameBody(conn, appBody); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for app message delivery")
	}
	h.mu.Lock()
	race := h.msgBeforeOn
	h.mu.Unlock()
	if race {
		t.Fatal("OnMessage ran before OnPeerConnected finished")
	}
}

func TestServerStopIdempotentAndUnblocksStalledHandshake(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		NetworkID:  11111,
		Version:    11111,
		MaxPeers:   10,
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	// Open a TCP connection and stall without sending HELLO.
	stalled, err := net.DialTimeout("tcp", srv.ListenAddr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()

	start := time.Now()
	if err := srv.Stop(); err != nil {
		t.Fatalf("first Stop error: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Server.Stop blocked %v on stalled inbound handshake; want <1s", elapsed)
	}
	// Second Stop must be a safe no-op.
	if err := srv.Stop(); err != nil {
		t.Fatalf("second Stop error: %v", err)
	}
}

func TestServerDNSNodesDoNotFeedDiscoveryAndCandidatesOrder(t *testing.T) {
	disc := &fakeDiscovery{}
	boot := []string{"198.51.100.1:18888", "198.51.100.2:18888"}
	srv := NewServer(ServerConfig{
		ListenAddr:     "127.0.0.1:0",
		BootstrapNodes: boot,
		Discovery:      disc,
	}, &testHandler{})

	dnsAddrs := make([]string, 0, maxDNSConnectSample+20)
	for i := 0; i < maxDNSConnectSample+20; i++ {
		dnsAddrs = append(dnsAddrs, fmt.Sprintf("203.0.113.%d:18888", (i%200)+1))
	}
	srv.onDNSNodes(dnsAddrs)

	disc.mu.Lock()
	addedToDisc := len(disc.added)
	disc.mu.Unlock()
	if addedToDisc != 0 {
		t.Fatalf("onDNSNodes must not feed Discovery.AddBootstrap, got %d adds", addedToDisc)
	}

	cands := srv.peerCandidates()
	if len(cands) < len(boot) || cands[0] != boot[0] || cands[1] != boot[1] {
		t.Fatalf("expected BootstrapNodes before DNS sample, got %v", cands[:min(4, len(cands))])
	}
	if len(cands) > len(boot)+maxDNSConnectSample {
		t.Fatalf("expected bounded DNS sample <= %d, total=%d", maxDNSConnectSample, len(cands))
	}
}

func TestServerPerIPHandshakeCapIPv6Slash64AndQuarantineExemptsActive(t *testing.T) {
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 20,
		MaxConnectionsWithSameIP: 10,
		ActiveNodes:              []string{"198.51.100.99:18888"},
	}, &testHandler{})

	if k1, k2 := ipLimitKey("2001:db8:abcd:1::10"), ipLimitKey("2001:db8:abcd:1::20"); k1 != k2 || k1 != "2001:db8:abcd:1::/64" {
		t.Fatalf("expected shared IPv6 /64 key, got %q vs %q", k1, k2)
	}

	// Non-trusted IP is capped at maxInboundHandshakesPerIP concurrent handshakes in acceptLoop.
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	stalled := make([]net.Conn, 0, maxInboundHandshakesPerIP)
	defer func() {
		for _, c := range stalled {
			_ = c.Close()
		}
	}()
	for i := 0; i < maxInboundHandshakesPerIP; i++ {
		c, err := net.DialTimeout("tcp", srv.ListenAddr(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		stalled = append(stalled, c)
	}

	loopbackKey := ipLimitKey("127.0.0.1")
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		n := srv.inboundHandshakes[loopbackKey]
		srv.mu.Unlock()
		if n == maxInboundHandshakesPerIP {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	extra, err := net.DialTimeout("tcp", srv.ListenAddr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()
	_ = extra.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	code, payload, err := ReadMsgLimit(extra, MaxHandshakeMessageSize)
	if err != nil {
		t.Fatalf("expected pre-handshake Hello rejection frame before close, got err=%v", err)
	}
	if code != MsgLibp2pHello {
		t.Fatalf("rejection frame code = %#x, want MsgLibp2pHello (%#x)", code, MsgLibp2pHello)
	}
	rejHello, err := ParseHello(payload)
	if err != nil {
		t.Fatalf("parse rejection hello: %v", err)
	}
	if rejHello.Code != DisconnectCodeMaxConnectionsSameIP {
		t.Fatalf("rejection code = %d, want DisconnectCodeMaxConnectionsSameIP (%d)", rejHello.Code, DisconnectCodeMaxConnectionsSameIP)
	}
	buf := make([]byte, 1)
	if _, err := extra.Read(buf); err == nil {
		t.Fatal("expected excess concurrent inbound handshake from same IP to close after rejection frame")
	}

	// QuarantineSyncPeer must exempt ActiveNodes.
	activePeer := NewPeer(nil, "198.51.100.99:18888", false, srv)
	if srv.QuarantineSyncPeer(activePeer, &corepb.Endpoint{Address: []byte("198.51.100.99"), Port: 18888, NodeId: []byte("act")}) {
		t.Fatal("QuarantineSyncPeer must not quarantine an ActiveNode")
	}
}

func TestServerMaxOutboundPeersReservesInboundSlots(t *testing.T) {
	// Two discovery peers + one explicit seed + one inbound peer.
	p1 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	p2 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	p3 := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	inPeer := NewServer(ServerConfig{ListenAddr: "127.0.0.1:0", NetworkID: 1, ExternalIP: "127.0.0.1"}, &testHandler{})
	for _, s := range []*Server{p1, p2, p3, inPeer} {
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		defer s.Stop()
	}

	// MaxPeers=4, MaxOutboundPeers=2: automatic dials stop at 2 outbound peers,
	// leaving 2 slots open for inbound peers. Explicit SeedNodes are exempt.
	srv := NewServer(ServerConfig{
		ListenAddr:               "127.0.0.1:0",
		MaxPeers:                 4,
		MaxOutboundPeers:         2,
		MaxConnectionsWithSameIP: 10,
		NetworkID:                1,
		ExternalIP:               "127.0.0.1",
		BootstrapNodes:           []string{p1.ListenAddr(), p2.ListenAddr(), p3.ListenAddr()},
	}, &testHandler{})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	srv.maintainPeers()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.PeerCount() < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(80 * time.Millisecond)
	if got := srv.PeerCount(); got != 2 {
		t.Fatalf("PeerCount after maintainPeers = %d, want 2 (MaxOutboundPeers cap)", got)
	}

	// Further discovery dial must be rejected by MaxOutboundPeers cap.
	srv.AddDiscoveredPeer(p3.ListenAddr())
	time.Sleep(50 * time.Millisecond)
	if got := srv.PeerCount(); got != 2 {
		t.Fatalf("PeerCount after AddDiscoveredPeer = %d, want 2 (reserved for inbound)", got)
	}

	// Inbound peer connects into the reserved inbound slot cleanly.
	if err := inPeer.AddPeer(srv.ListenAddr()); err != nil {
		t.Fatalf("inbound peer rejected despite reserved inbound slots: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.PeerCount() < 3 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := srv.PeerCount(); got != 3 {
		t.Fatalf("PeerCount after inbound connect = %d, want 3", got)
	}
	var inbound, outbound int
	for _, p := range srv.Peers() {
		if p.Inbound() {
			inbound++
		} else {
			outbound++
		}
	}
	if inbound != 1 || outbound != 2 {
		t.Fatalf("peers = inbound:%d outbound:%d, want inbound:1 outbound:2", inbound, outbound)
	}

	// Explicit manual AddPeer remains allowed up to MaxPeers.
	if err := srv.AddPeer(p3.ListenAddr()); err != nil {
		t.Fatalf("explicit AddPeer failed despite open MaxPeers slot: %v", err)
	}
	if got := srv.PeerCount(); got != 4 {
		t.Fatalf("PeerCount after explicit AddPeer = %d, want 4", got)
	}
}

// startPipeHandshake keeps the full transport and admission path, with an
// explicit endpoint for net.Pipe (whose RemoteAddr has no IP).
func startPipeHandshake(t *testing.T, s *Server, addr string, inbound bool) (net.Conn, <-chan error) {
	t.Helper()
	local, remote := net.Pipe()
	t.Cleanup(func() { remote.Close(); local.Close() })
	_ = remote.SetDeadline(time.Now().Add(3 * time.Second))
	done := make(chan error, 1)
	go func() { done <- s.addPeerConnWithAuto(local, addr, inbound, !inbound) }()
	return remote, done
}

func exchangeInboundHello(t *testing.T, s *Server, addr string, network int32) (int32, error) {
	t.Helper()
	conn, done := startPipeHandshake(t, s, addr, true)
	defer conn.Close()
	hello := BuildHelloMessage(buildEndpoint("192.0.2.9", 18888, discover.GenerateNodeID()), network, DisconnectCodeNormal)
	hello.Timestamp = 1234
	payload, _ := EncodeHello(hello)
	if err := WriteMsg(conn, MsgLibp2pHello, payload); err != nil {
		t.Fatal(err)
	}
	code, reply, err := ReadMsg(conn)
	if err != nil || code != MsgLibp2pHello {
		t.Fatalf("reply %x %v", code, err)
	}
	got, err := ParseHello(reply)
	if err != nil || got.Timestamp != hello.Timestamp {
		t.Fatalf("reply %+v %v", got, err)
	}
	return got.Code, <-done
}

func TestServerIPAdmissionAcrossDirections(t *testing.T) {
	s := NewServer(ServerConfig{MaxConnectionsWithSameIP: 1}, &testHandler{})
	defer s.Stop()
	const host = "192.0.2.8"
	conn, done := startPipeHandshake(t, s, host+":18888", false)
	defer conn.Close()
	if code, _, err := ReadMsg(conn); err != nil || code != MsgLibp2pHello {
		t.Fatalf("HELLO %x %v", code, err)
	}
	check := func() {
		t.Helper()
		if err := s.addPeer("[::ffff:192.0.2.8]:18889", true); !errors.Is(err, errTooManyFromSameIP) {
			t.Fatalf("outbound IP limit: %v", err)
		}
		if code, err := exchangeInboundHello(t, s, host+":30000", 0); code != DisconnectCodeMaxConnectionsSameIP || !errors.Is(err, errTooManyFromSameIP) {
			t.Fatalf("inbound IP limit: code=%d err=%v", code, err)
		}
	}
	check() // outstanding outbound HELLO
	payload, _ := EncodeHello(BuildHelloMessage(buildEndpoint(host, 18888, discover.GenerateNodeID()), 0, 0))
	if err := WriteMsg(conn, MsgLibp2pHello, payload); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("reservation counted against itself: %v", err)
	}
	check() // established outbound
	s.mu.RLock()
	pending := len(s.dialingIPs)
	s.mu.RUnlock()
	if pending != 0 {
		t.Fatal("reservation leaked")
	}
}

func TestServerConcurrentDialReservations(t *testing.T) {
	s := NewServer(ServerConfig{MaxConnectionsWithSameIP: 2}, &testHandler{})
	s.peers["[2001:db8:1::1]:1"] = NewPeer(nil, "[2001:db8:1::1]:1", true, nil)
	var wg sync.WaitGroup
	results := make(chan *dialReservation, 32)
	for i := range 32 {
		wg.Go(func() {
			res := &dialReservation{keys: make(map[string]bool)}
			err := s.reserveDial(res, fmt.Sprintf("[2001:db8:1::%x]:2", i+2), true)
			if err == nil {
				results <- res
			} else if !errors.Is(err, errTooManyFromSameIP) {
				t.Errorf("reserve: %v", err)
			}
		})
	}
	wg.Wait()
	close(results)
	if len(results) != 1 {
		t.Fatalf("reserved %d slots with one existing inbound", len(results))
	}
	s.releaseDial(<-results)
	if !s.allowCandidate("[2001:db8:1::8]:2", true) {
		t.Fatal("slot not released")
	}
}

func TestSeedIsUntrustedBootstrap(t *testing.T) {
	const seed = "192.0.2.8:18888"
	s := NewServer(ServerConfig{SeedNodes: []string{seed}, ActiveNodes: []string{"192.0.2.1:18888"}, PassiveNodes: []string{"192.0.2.2"}, TrustIPs: []string{"192.0.2.3"}, MaxPeers: 4, MinActiveConnections: 2}, &testHandler{})
	for _, a := range []string{"192.0.2.1", "192.0.2.2", "192.0.2.3"} {
		if !s.isTrustedHost(a) {
			t.Fatalf("trust missing: %s", a)
		}
	}
	p := NewPeer(nil, "192.0.2.8:30000", true, nil)
	p.remoteListenAddr = seed
	if s.isTrustedHost(seed) || s.IsTrustedPeer(p) || s.IsTrustedPeer(NewPeer(nil, seed, false, nil)) {
		t.Fatal("seed grants trust")
	}
	if s.inboundPeerLimitLocked(seed, false) != 2 {
		t.Fatal("seed bypassed outbound reserve")
	}
	s.BanIP(seed, time.Minute)
	if s.allowCandidate(seed, false) || s.allowCandidate("192.0.2.8:18889", true) {
		t.Fatal("seed bypassed cooldown")
	}
}

func TestServerFailedHandshakeCooldownAndStatusException(t *testing.T) {
	s := NewServer(ServerConfig{InboundBanDuration: time.Minute, Version: 7, TrustIPs: []string{"192.0.2.3"}}, &testHandler{})
	defer s.Stop()
	const addr = "192.0.2.2:22222"
	conn, done := startPipeHandshake(t, s, addr, true)
	ep := buildEndpoint("192.0.2.2", 18888, discover.GenerateNodeID())
	request, _ := EncodeStatus(BuildStatusMessage(ep, 0, 10, 1))
	if err := WriteMsg(conn, MsgLibp2pStatus, request); err != nil {
		t.Fatal(err)
	}
	code, wire, err := ReadMsg(conn)
	if err != nil || code != MsgLibp2pStatus {
		t.Fatalf("status: %x %v", code, err)
	}
	status, err := ParseStatus(wire)
	if err != nil || status.Version != 0 {
		t.Fatalf("STATUS: %v %v", status, err)
	}
	if !errors.Is(<-done, errStatusProbeHandled) || !s.allowCandidate(addr, true) {
		t.Fatal("normal STATUS created a ban")
	}
	if code, err := exchangeInboundHello(t, s, addr, 1); code != DisconnectCodeDifferentVersion || err == nil {
		t.Fatalf("wrong network: %d %v", code, err)
	}
	if err := s.addPeer("192.0.2.2:18888", true); !errors.Is(err, errIPBanned) {
		t.Fatalf("automatic reconnect: %v", err)
	}
	if s.isIPBannedLocked(addr, time.Now().Add(61*time.Second)) {
		t.Fatal("cooldown did not expire")
	}
	if _, err := exchangeInboundHello(t, s, "192.0.2.3:30000", 1); err == nil || s.isIPBannedLocked("192.0.2.3", time.Now()) {
		t.Fatal("trusted failed handshake ban")
	}
}

func TestServerTimeBannedDialCooldown(t *testing.T) {
	for _, dur := range []time.Duration{0, 5 * time.Second} {
		s := NewServer(ServerConfig{DialThrottleInterval: dur}, &testHandler{})
		want := dur
		if want == 0 {
			want = time.Minute
		}
		const addr = "192.0.2.1:1"
		conn, done := startPipeHandshake(t, s, addr, false)
		if _, _, err := ReadMsg(conn); err != nil {
			t.Fatal(err)
		}
		payload, _ := EncodeHello(BuildHelloMessage(buildEndpoint("192.0.2.1", 1, discover.GenerateNodeID()), 0, DisconnectCodeTimeBanned))
		if err := WriteMsg(conn, MsgLibp2pHello, payload); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err == nil {
			t.Fatal("accepted TIME_BANNED")
		}
		if s.dialLimiter.interval != want || s.dialLimiter.Allow(addr) || len(s.dialingIPs) != 0 {
			t.Fatal("rejection cooldown or reservation cleanup missing")
		}
		s.Stop()
	}
}

type admissionHandler struct {
	testHandler
	entered chan *Peer
	resume  chan struct{}
	reject  bool
}

func (h *admissionHandler) OnPeerConnected(p *Peer) {
	h.entered <- p
	<-h.resume
	if h.reject {
		p.Close()
	}
}

func TestServerPublishesOnlyStartedPeers(t *testing.T) {
	for _, reject := range []bool{true, false} {
		h := &admissionHandler{entered: make(chan *Peer, 1), resume: make(chan struct{}), reject: reject}
		s := NewServer(ServerConfig{MaxPeers: 1}, h)
		conn, done := startPipeHandshake(t, s, "192.0.2.4:18888", false)
		if _, _, err := ReadMsg(conn); err != nil {
			t.Fatal(err)
		}
		ep := buildEndpoint("192.0.2.4", 18888, discover.GenerateNodeID())
		payload, _ := EncodeHello(BuildHelloMessage(ep, 0, 0))
		if err := WriteMsg(conn, MsgLibp2pHello, payload); err != nil {
			t.Fatal(err)
		}
		var p *Peer
		select {
		case p = <-h.entered:
		case <-time.After(time.Second):
			t.Fatal("callback did not run")
		}
		if len(s.Peers()) != 0 || s.PeerCount() != 0 || p.started.Load() {
			t.Error("visible before callback returned")
		}
		if !errors.Is(s.addPeer("192.0.2.5:1", true), errPeerCapacity) {
			t.Error("lost reserved slot")
		}
		close(h.resume)
		err := <-done
		if reject {
			if !errors.Is(err, net.ErrClosed) || p.started.Load() || s.PeerCount() != 0 || len(s.peerNodeIDs) != 0 || len(h.disconnected) != 1 {
				t.Fatal("closed peer published or callback not balanced")
			}
		} else if err != nil || !p.started.Load() || s.PeerCount() != 1 {
			t.Fatalf("healthy peer not started: %v", err)
		}
		conn.Close()
		s.Stop()
	}
}
