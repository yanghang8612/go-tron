package p2p

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	randv2 "math/rand/v2"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tronprotocol/go-tron/p2p/discover"
	"github.com/tronprotocol/go-tron/p2p/dns"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

const (
	// defaultMaxConnectionsWithSameIP mirrors java-tron libp2p ChannelManager
	// (maxConnectionsWithSameIp = 2 from config.conf default).
	defaultMaxConnectionsWithSameIP = 2
	// maxInboundHandshakesPerIP prevents a single IP/prefix from exhausting all
	// 64 inbound handshake goroutine slots.
	maxInboundHandshakesPerIP = 4
	// maxRejectedPeers bounds the application-level peer quarantine map.
	maxRejectedPeers = 2000
	// maxDynamicTrustedHosts bounds runtime dynamic trusted host additions.
	maxDynamicTrustedHosts = 256
	// maxDNSConnectSample caps how many DNS tree entries are retained/sampled.
	maxDNSConnectSample = 128
	// maintainInterval is how often we check whether seed nodes need reconnection.
	maintainInterval = 10 * time.Second
	// defaultDisconnectCheckInterval matches libp2p ConnPoolService random disconnect period (30s).
	defaultDisconnectCheckInterval = 30 * time.Second
	// defaultDialTimeout bounds the TCP-connect half of an outbound attempt.
	// The libp2p handshake has its own 10-second deadline after connect.
	defaultDialTimeout = 10 * time.Second
	// maxConcurrentInboundHandshakes bounds async inbound handshake goroutines so
	// slow or hung peers cannot block acceptLoop or exhaust goroutine memory.
	maxConcurrentInboundHandshakes = 64
	// maxTrustedInboundHandshakes reserves dedicated pending handshake slots for
	// trusted/active/passive/FastForward peers (matching libp2p 2.3.0 reserve of 8).
	maxTrustedInboundHandshakes = 8
	// maxPendingRejectWrites bounds concurrent write-only pre-handshake rejection
	// responses sent to banned or over-limit sockets without reading any input.
	maxPendingRejectWrites = 32
	rejectWriteTimeout     = 2 * time.Second
	// maxDialWorkers and maxDialQueueSize bound tracked async outbound dials so
	// discovery/seed/cache/maintain reconnects never block UDP packet workers or
	// spawn unbounded goroutines.
	maxDialWorkers   = 32
	maxDialQueueSize = 256
)

var (
	// ErrServerRunning is returned by Start when the server is already starting or running.
	ErrServerRunning = errors.New("p2p server already running")
	// ErrServerStopped is returned by Start when the server has already been stopped.
	ErrServerStopped = errors.New("p2p server already stopped")
)

type serverState int

const (
	serverInitial serverState = iota
	serverStarting
	serverRunning
	serverStopped
)

type dialTask struct {
	addr     string
	autoDial bool
	logLabel string
}

// errStatusProbeHandled is returned after answering an inbound STATUS (0xFC)
// probe so the caller closes the short-lived TCP socket without an error log.
var errStatusProbeHandled = errors.New("status probe handled")

// errDuplicatePeer is returned by addPeerConn when the peer ID is already
// connected. Callers must close the connection.
var errDuplicatePeer = errors.New("duplicate peer")

// errAlreadyConnected is the cheap pre-dial result for an endpoint already in
// the peer map. Unlike errDuplicatePeer, it does not indicate that a remote
// node ID collided during handshake and is therefore routine discovery noise.
var errAlreadyConnected = errors.New("peer endpoint already connected")

// errTooManyFromSameIP is returned when a peer exceeds the per-IP cap.
var errTooManyFromSameIP = errors.New("too many connections from same IP")

// errPeerCapacity is returned when MaxPeers is already occupied. It is kept
// distinct from net.ErrClosed so callers can treat normal discovery saturation
// as a non-error without hiding actual socket closure failures.
var errPeerCapacity = errors.New("peer capacity reached")

// errDialThrottled is returned by AddPeer when the per-address dial throttle
// is still in cooldown. Callers (maintainPeers, discovery's onNewPeer
// callback) should silently swallow it instead of logging.
var errDialThrottled = errors.New("dial throttled")

// errApplicationPeerRejected is returned while an endpoint that explicitly
// failed TRON application compatibility is quarantined.
var errApplicationPeerRejected = errors.New("application peer quarantined")

// errIPBanned is returned when a non-trusted remote IP reconnects
// within the short-term ban window (DisconnectCodeTimeBanned = 3).
var errIPBanned = errors.New("peer IP temporarily banned")

// defaultInboundBanDuration matches libp2p ChannelManager DEFAULT_BAN_TIME (60s).
const defaultInboundBanDuration = 60 * time.Second

// maxBannedNodes matches libp2p ChannelManager bannedNodes cache size (2000).
const maxBannedNodes = 2000

// Let Java's TIME_BANNED window expire before the next automatic attempt.
const defaultDialThrottleInterval = defaultInboundBanDuration

// applicationPeerRejectCooldown prevents discovery from reconnecting every
// few seconds to a peer that explicitly reported FORKED/FETCH_FAIL for our
// current historical range. Ordinary EOF/timeouts do not enter this cooldown.
const applicationPeerRejectCooldown = 30 * time.Minute

// dishonestPeerRejectCooldown keeps explicitly dishonest/invalid-block sync
// peers (e.g. stub nodes advertising live tip in Hello/INV while refusing sync
// with remain=0 below their advertised head) out of outbound slots much longer
// than transient unresponsive peers.
const dishonestPeerRejectCooldown = 4 * time.Hour

// maxPersistedPeers keeps enough recently successful endpoints to repopulate a
// restarted node without letting stale history crowd the built-in bootstrap
// candidates out of a MaxPeers-sized reconnect round.
const maxPersistedPeers = 16

// Discovery is the surface the Server uses from the Kademlia discovery service.
// Real implementation: *discover.Service. Tests can substitute a fake.
type Discovery interface {
	Start()
	Stop()
	AddBootstrap(addrs []string)
}

// ServerConfig holds P2P server configuration.
type ServerConfig struct {
	ListenAddr              string        // "host:port" to listen on
	MaxPeers                int           // max peers allowed
	SeedNodes               []string      // explicit peers to dial (CLI --seednode)
	ActiveNodes             []string      // persistent outbound peers (like java-tron node.active)
	PassiveNodes            []string      // trusted inbound peers/IPs (like java-tron node.passive)
	TrustIPs                []string      // trusted IPs bypassing ban, per-IP limits, and outbound reserve
	BootstrapNodes          []string      // built-in fallback peers fed into Discovery.AddBootstrap (e.g. params.MainnetBootstrapNodes)
	Discovery               Discovery     // optional; nil = no discovery
	MinActiveConnections    int           // reserved outbound slots out of MaxPeers (0 = no reservation)
	MaxOutboundPeers        int           // max automatic outbound peers out of MaxPeers (0 = unlimited up to MaxPeers)
	InboundBanDuration      time.Duration // cooldown for disconnected non-trust inbound IPs (0 = disabled)
	DisconnectionPolicy     bool          // periodically evict 1 random non-trust inbound peer at capacity
	DisconnectCheckInterval time.Duration // interval for DisconnectionPolicy (0 = 30s default)
	NodeDetectEnable        bool          // enables background 0xFC STATUS detector over discovered candidates
	DNSTreeURLs             []string      // EIP-1459 TRON DNS discovery trees (e.g. params.MainnetDNSTreeURLs)
	// PeerCachePath stores recently successful outbound endpoints, one per line.
	// Empty disables persistence. Cached peers are attempted immediately after a
	// restart, before UDP discovery has to rebuild its in-memory routing table.
	PeerCachePath string

	// Libp2p handshake parameters. NodeID must be 64 bytes. NetworkID is NOT
	// defaulted when 0 (0 = private/custom chain; 11111 = Mainnet,
	// 201910292 = Nile, 1 = Shasta). If Version is 0, it defaults to
	// Libp2pProtocolVersion (1).
	NodeID       []byte // 64-byte node identity
	NetworkID    int32  // network discriminator (0 = private/custom, 11111 = Mainnet, 201910292 = Nile, 1 = Shasta)
	Version      int32  // protocol version; defaults to Libp2pProtocolVersion (1)
	ExternalIP   string // IPv4 ASCII string used in HelloMessage.from.address
	ExternalIPv6 string // optional IPv6 ASCII string used in HelloMessage.from.addressIpv6
	EnableIPv6   bool   // prefer IPv6 addresses when resolving dual-stack DNS entries
	Port         int32  // our TCP port, echoed in HelloMessage.from.port

	// MaxConnectionsWithSameIP caps inbound and automatic outbound connections from a single remote IP.
	// 0 → default (2), matching java-tron ChannelManager.processPeer().
	MaxConnectionsWithSameIP int

	// DialThrottleInterval is the minimum gap between outbound dial attempts
	// to the same address. Zero ⇒ default (60s); negative ⇒ disabled.
	DialThrottleInterval time.Duration

	// DialTimeout bounds outbound TCP connection establishment. Zero or a
	// negative value uses the 10-second default.
	DialTimeout time.Duration
}

// Server manages TCP connections to peers.
type Server struct {
	config              ServerConfig
	handler             Handler
	listener            net.Listener
	peers               map[string]*Peer
	startingPeers       map[string]*Peer  // admitted, hidden until OnPeerConnected and Start finish
	dialingIPs          map[string]int    // resolved outbound IP reservations through HELLO
	localIPs            map[string]bool   // interface addresses for wildcard listeners
	peerNodeIDs         map[string]string // remote libp2p node ID hex -> peer ID
	mu                  sync.RWMutex
	state               serverState
	quit                chan struct{}
	stopDone            chan struct{}
	ctx                 context.Context
	cancel              context.CancelFunc
	subsysMu            sync.Mutex         // serializes sub-component Start vs Stop
	startWG             sync.WaitGroup     // tracks Start bind-to-publish window so Stop never returns before ln closes
	afterListen         func(net.Listener) // optional test hook invoked after Listen before publishing s.listener
	wg                  sync.WaitGroup
	connWG              sync.WaitGroup // connection setup and OnPeerConnected; admission guarded by mu
	peerWG              sync.WaitGroup // admitted peers through full exit including OnPeerDisconnected
	dialMu              sync.Mutex
	dialStopped         bool
	dialQueue           []dialTask
	dialPending         map[string]struct{}
	dialWorkers         int
	dialWG              sync.WaitGroup
	inboundSem          chan struct{} // bounds concurrent ordinary inbound handshakes
	trustedInboundSem   chan struct{} // dedicated pending handshake reserve for trusted IPs
	rejectWriteSem      chan struct{} // bounds write-only pre-handshake rejection goroutines
	writeBudget         *writeBudget  // shared per-peer and global pending outbound write budget
	maintainCh          chan struct{} // signals the maintain loop to reconnect now
	maintainMu          sync.Mutex    // serializes reconnect rounds and candidate rotation
	maintainPos         int           // next peerCandidates index considered by maintainPeers
	dialLimiter         *dialLimiter  // per-addr outbound dial throttle; nil ⇒ disabled
	peerCacheMu         sync.Mutex
	cachedPeers         []string // most recently successful first; bounded by maxPersistedPeers
	dnsPeers            []string
	rejectedPeers       map[string]time.Time
	bannedNodes         map[string]time.Time
	inboundHandshakes   map[string]int
	handshakeConns      map[net.Conn]struct{}
	trustMu             sync.RWMutex
	trustedHosts        map[string]struct{}
	dynamicTrustedHosts map[string]struct{}
	dynamicActiveNodes  []string
	detector            *NodeDetector
	dnsClient           *dns.Client
}

// NewServer creates a new P2P server.
func NewServer(config ServerConfig, handler Handler) *Server {
	if config.MaxPeers <= 0 {
		config.MaxPeers = 30
	}
	if config.MaxOutboundPeers < 0 {
		config.MaxOutboundPeers = 0
	}
	if config.MaxOutboundPeers > 0 {
		if config.MaxOutboundPeers > config.MaxPeers {
			config.MaxOutboundPeers = config.MaxPeers
		}
		if config.MinActiveConnections > config.MaxOutboundPeers {
			config.MaxOutboundPeers = config.MinActiveConnections
			if config.MaxOutboundPeers > config.MaxPeers {
				config.MaxOutboundPeers = config.MaxPeers
			}
		}
	}
	// Apply libp2p handshake defaults.
	// NetworkID is NOT defaulted: 0 is a valid value (java-tron's libp2p
	// Parameter.nodeP2pVersion defaults to 0 when the config omits p2p.version).
	// Callers must set NetworkID explicitly to match their target chain.
	if len(config.NodeID) != 64 {
		config.NodeID = discover.GenerateNodeID()
	}
	if config.Version == 0 {
		config.Version = Libp2pProtocolVersion
	}
	if strings.TrimSpace(config.ExternalIP) == "" &&
		strings.TrimSpace(config.ExternalIPv6) == "" &&
		!(config.EnableIPv6 && isSpecificIPv6HostPort(config.ListenAddr)) {
		config.ExternalIP = "127.0.0.1"
	}
	if config.MaxConnectionsWithSameIP <= 0 {
		config.MaxConnectionsWithSameIP = defaultMaxConnectionsWithSameIP
	}
	if config.DialTimeout <= 0 {
		config.DialTimeout = defaultDialTimeout
	}
	throttle := config.DialThrottleInterval
	if throttle == 0 {
		throttle = defaultDialThrottleInterval
	}
	var limiter *dialLimiter
	if throttle > 0 {
		limiter = newDialLimiter(throttle)
	}
	cachedPeers, err := loadPeerCache(config.PeerCachePath)
	if err != nil {
		log.Warn("Failed to load P2P peer cache", "path", config.PeerCachePath, "err", err)
	}

	trustedHosts := make(map[string]struct{})
	for _, list := range [][]string{config.TrustIPs, config.PassiveNodes, config.ActiveNodes} {
		for _, entry := range list {
			if host := normalizeHost(entry); host != "" {
				trustedHosts[host] = struct{}{}
				if net.ParseIP(host) == nil {
					rctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
					if ips, err := net.DefaultResolver.LookupIPAddr(rctx, host); err == nil {
						for _, ipAddr := range ips {
							if s := normalizeHost(ipAddr.IP.String()); s != "" {
								trustedHosts[s] = struct{}{}
							}
						}
					}
					cancel()
				}
			}
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	srv := &Server{
		config:              config,
		handler:             handler,
		peers:               make(map[string]*Peer),
		startingPeers:       make(map[string]*Peer),
		dialingIPs:          make(map[string]int),
		localIPs:            localInterfaceIPs(config.ListenAddr),
		peerNodeIDs:         make(map[string]string),
		quit:                make(chan struct{}),
		stopDone:            make(chan struct{}),
		ctx:                 ctx,
		cancel:              cancel,
		dialPending:         make(map[string]struct{}),
		inboundSem:          make(chan struct{}, maxConcurrentInboundHandshakes),
		trustedInboundSem:   make(chan struct{}, maxTrustedInboundHandshakes),
		rejectWriteSem:      make(chan struct{}, maxPendingRejectWrites),
		writeBudget:         newWriteBudget(defaultMaxPeerWriteBytes, defaultMaxGlobalWriteBytes),
		maintainCh:          make(chan struct{}, 1),
		dialLimiter:         limiter,
		cachedPeers:         cachedPeers,
		rejectedPeers:       make(map[string]time.Time),
		bannedNodes:         make(map[string]time.Time),
		inboundHandshakes:   make(map[string]int),
		handshakeConns:      make(map[net.Conn]struct{}),
		trustedHosts:        trustedHosts,
		dynamicTrustedHosts: make(map[string]struct{}),
	}
	if config.NodeDetectEnable {
		srv.detector = NewNodeDetectorContext(func(ctx context.Context, addr string) (*StatusProbeResult, error) {
			return srv.ProbePeerStatusCtx(ctx, addr, defaultStatusProbeTimeout)
		})
	}
	if len(config.DNSTreeURLs) > 0 {
		srv.dnsClient = dns.NewClient(config.DNSTreeURLs, config.EnableIPv6, srv.onDNSNodes)
		srv.dnsClient.SetEnableIPv4(serverHasLocalIPv4(config))
		srv.dnsClient.SetLocalNodeID(config.NodeID)
		srv.dnsClient.SetConfiguredOnly(true)
	}
	return srv
}

func (s *Server) onDNSNodes(addrs []string) {
	if s == nil {
		return
	}
	select {
	case <-s.quit:
		return
	default:
	}
	// Shuffle & sample DNS candidates locally instead of flooding discover.Service.AddBootstrap
	// (which would otherwise accumulate thousands of persistent UDP Ping seeds).
	shuffled := s.excludeLocal(addrs)
	randv2.Shuffle(len(shuffled), func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})
	s.peerCacheMu.Lock()
	s.dnsPeers = shuffled
	s.peerCacheMu.Unlock()
	if s.detector != nil {
		sample := shuffled
		if len(sample) > detectorMaxNodes {
			sample = sample[:detectorMaxNodes]
		}
		s.detector.replaceDNSCandidates(sample)
	}
	select {
	case s.maintainCh <- struct{}{}:
	default:
	}
}

// tcpNetwork returns "tcp4" when IPv6 is disabled so dual-stack hosts do not
// silently accept or dial IPv6 connections (Zellic 3.16).
func (s *Server) tcpNetwork() string {
	if s != nil && s.config.EnableIPv6 {
		return "tcp"
	}
	return "tcp4"
}

func (s *Server) tcpListenNetwork() string {
	if s != nil && s.config.EnableIPv6 {
		return "tcp"
	}
	// If an explicit IPv6 literal was passed (e.g., tests binding [::1]:0),
	// honor the explicit host while still forcing IPv4-only on wildcards like ":18888".
	if s != nil && isIPv6HostPort(s.config.ListenAddr) {
		return "tcp"
	}
	return "tcp4"
}

func isIPv6HostPort(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil || host == "" {
		return false
	}
	parsed, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
	if err != nil {
		return false
	}
	return parsed.Is6() && !parsed.Is4In6()
}

func isSpecificIPv6HostPort(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil || host == "" {
		return false
	}
	parsed, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
	if err != nil {
		return false
	}
	return parsed.Is6() && !parsed.Is4In6() && !parsed.IsUnspecified()
}

func serverHasLocalIPv4(config ServerConfig) bool {
	if config.EnableIPv6 && isSpecificIPv6HostPort(config.ListenAddr) {
		return false
	}
	ep := buildDualStackEndpoint(config.ExternalIP, config.ExternalIPv6, config.Port, config.NodeID)
	if len(ep.Address) > 0 {
		return true
	}
	return len(ep.AddressIpv6) == 0
}

func (s *Server) isStopped() bool {
	if s == nil {
		return true
	}
	s.mu.RLock()
	stopped := s.state == serverStopped
	s.mu.RUnlock()
	return stopped
}

// Start begins listening and dials seed nodes.
func (s *Server) Start() error {
	if s == nil {
		return errors.New("nil p2p server")
	}
	s.mu.Lock()
	switch s.state {
	case serverStarting, serverRunning:
		s.mu.Unlock()
		return ErrServerRunning
	case serverStopped:
		s.mu.Unlock()
		return ErrServerStopped
	}
	s.state = serverStarting
	s.startWG.Add(1)
	baseCtx := s.ctx
	afterListen := s.afterListen
	s.mu.Unlock()

	startDone := false
	finishStartBind := func() {
		if !startDone {
			startDone = true
			s.startWG.Done()
		}
	}
	defer finishStartBind()

	if baseCtx == nil {
		baseCtx = context.Background()
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(baseCtx, s.tcpListenNetwork(), s.config.ListenAddr)
	if err != nil {
		s.mu.Lock()
		if s.state == serverStarting {
			s.state = serverInitial
		}
		s.mu.Unlock()
		return err
	}
	if afterListen != nil {
		afterListen(ln)
	}

	s.mu.Lock()
	if s.state != serverStarting {
		s.mu.Unlock()
		_ = ln.Close()
		return ErrServerStopped
	}
	s.listener = ln
	if s.config.Port == 0 {
		if ta, ok := ln.Addr().(*net.TCPAddr); ok {
			s.config.Port = int32(ta.Port)
		}
	}
	s.state = serverRunning
	s.wg.Add(2)
	s.mu.Unlock()
	// Listener and core loop WaitGroup counts are now published; release startWG
	// so Stop() can proceed to close s.listener and join s.wg.
	finishStartBind()
	log.Info("P2P listening", "addr", ln.Addr().String())

	go s.acceptLoop(ln)
	go s.maintainLoop()

	// Operator-supplied active peers and seeds are direct connectivity
	// requirements, not merely discovery hints. Dial them immediately even when
	// UDP discovery is enabled; otherwise cached/discovered peers can occupy
	// every slot before the first periodic maintenance round reaches them.
	dialed := make(map[string]struct{}, len(s.config.ActiveNodes)+len(s.config.SeedNodes))
	for _, group := range [][]string{s.config.ActiveNodes, s.config.SeedNodes} {
		for _, addr := range group {
			if addr == "" {
				continue
			}
			if _, seen := dialed[addr]; seen {
				continue
			}
			dialed[addr] = struct{}{}
			s.enqueueDial(addr, false, "Seed dial failed")
		}
	}

	// Start discovery, detector, and DNS services under subsysMu so a concurrent
	// Stop() never races with startup.
	s.subsysMu.Lock()
	stopped := s.isStopped()
	if !stopped {
		if s.config.Discovery != nil {
			// The optional setter keeps existing Discovery implementations compatible.
			if adv, ok := s.config.Discovery.(interface{ SetTCPPort(int) }); ok {
				adv.SetTCPPort(int(s.config.Port))
			}
			s.config.Discovery.Start()
		}
		if s.detector != nil {
			s.detector.AddCandidates(s.excludeLocal(s.cachedPeerSnapshot()))
			s.detector.AddCandidates(s.excludeLocal(s.config.BootstrapNodes))
			s.detector.Start()
		}
		if s.dnsClient != nil {
			s.dnsClient.Start()
		}
	}
	s.subsysMu.Unlock()
	if !stopped && s.config.Discovery != nil && !s.isStopped() {
		s.config.Discovery.AddBootstrap(s.peerCandidates())
	}

	// The discovery table is intentionally in-memory, but a deployment restart
	// should not discard every endpoint that just completed TRON-Hello. Reconnect
	// only the small durable success set immediately; the normal 10-second loop
	// adds explicit seeds and static bootstraps without a startup dial storm.
	for _, addr := range s.cachedPeerSnapshot() {
		s.enqueueDial(addr, true, "Cached peer reconnect failed")
	}

	return nil
}

// Stop shuts down the server and disconnects all peers. Safe to call multiple times
// or concurrently; every caller waits until full teardown completes.
func (s *Server) Stop() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.stopDone == nil {
		s.stopDone = make(chan struct{})
	}
	stopDone := s.stopDone
	first := s.state != serverStopped
	s.state = serverStopped
	if first {
		if s.quit != nil {
			close(s.quit)
		}
		if s.cancel != nil {
			s.cancel()
		}
	}
	s.mu.Unlock()
	if !first {
		<-stopDone
		return nil
	}
	defer close(stopDone)

	// Wait for any in-flight Start() bind/publish transition to either close its
	// freshly bound listener or publish s.listener + s.wg before continuing.
	s.startWG.Wait()

	// Halt queued async dials immediately before closing listener and subsystems.
	s.dialMu.Lock()
	s.dialStopped = true
	s.dialQueue = nil
	s.dialPending = nil
	s.dialMu.Unlock()

	s.mu.RLock()
	ln := s.listener
	s.mu.RUnlock()
	if ln != nil {
		_ = ln.Close()
	}

	// Stop DNS before detector and Discovery so onDNSNodes cannot call a stopped service.
	s.subsysMu.Lock()
	if s.dnsClient != nil {
		s.dnsClient.Stop()
	}
	if s.detector != nil {
		s.detector.Stop()
	}
	if s.config.Discovery != nil {
		s.config.Discovery.Stop()
	}
	s.subsysMu.Unlock()

	// Give almost-done handshakes (and in-flight pipe tests) a brief window to
	// observe s.quit cleanly, then close stalled pre-handshake sockets so Stop
	// never hangs for the full handshake timeout.
	done := make(chan struct{})
	go func() {
		s.connWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(150 * time.Millisecond):
		s.mu.Lock()
		conns := make([]net.Conn, 0, len(s.handshakeConns))
		for c := range s.handshakeConns {
			conns = append(conns, c)
		}
		s.mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	}

	// Join all admitted handshakes, application OnPeerConnected callbacks, and
	// tracked outbound dials before taking the peer snapshot so none can access
	// chain storage after Server.Stop returns.
	s.connWG.Wait()
	s.dialWG.Wait()

	// Snapshot peers and clear map before stopping to avoid deadlock:
	// p.Stop() waits for readLoop which calls removePeer which needs the lock.
	s.mu.Lock()
	peers := make([]*Peer, 0, len(s.peers))
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	s.peers = make(map[string]*Peer)
	s.peerNodeIDs = make(map[string]string)
	s.mu.Unlock()

	// Tell java-tron peers this node is intentionally leaving before closing
	// sockets. Abrupt deployment restarts can leave remote duplicate-peer and
	// dial-throttle state behind for minutes, defeating the durable peer cache.
	// Send concurrently so one write deadline does not multiply by MaxPeers.
	var goodbyeWG sync.WaitGroup
	goodbyeWG.Add(len(peers))
	for _, p := range peers {
		go func(p *Peer) {
			defer goodbyeWG.Done()
			p.GoodbyeAndClose(p2ppb.DisconnectReason_PEER_QUITING)
		}(p)
	}
	goodbyeWG.Wait()
	for _, p := range peers {
		p.Stop() // waits for read/write/keepalive goroutines after Close
	}

	// Wait for every admitted peer — including peers already removed from s.peers
	// by removePeer(p) or duplicate-nodeID eviction — to finish OnPeerDisconnected.
	s.peerWG.Wait()
	s.wg.Wait()
	log.Info("P2P server stopped")
	return nil
}

// ListenAddr returns the actual listen address (useful when port is 0).
func (s *Server) ListenAddr() string {
	s.mu.RLock()
	ln := s.listener
	s.mu.RUnlock()
	if ln == nil {
		return ""
	}
	return ln.Addr().String()
}

// PeerCount returns the number of connected peers.
func (s *Server) PeerCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.peers)
}

// NetworkID returns the libp2p networkId this server advertises in its
// Hello (= java-tron's `p2p.version` config field).
func (s *Server) NetworkID() int32 {
	return s.config.NetworkID
}

// LocalEndpoint returns the endpoint this node advertises in libp2p and TRON
// hello messages. Callers receive a copy so they cannot mutate server config.
func (s *Server) LocalEndpoint() *corepb.Endpoint {
	s.mu.RLock()
	port := s.config.Port
	extIP := s.config.ExternalIP
	extIPv6 := s.config.ExternalIPv6
	nodeID := s.config.NodeID
	ln := s.listener
	s.mu.RUnlock()
	if port <= 0 && ln != nil {
		if ta, ok := ln.Addr().(*net.TCPAddr); ok && ta.Port > 0 {
			port = int32(ta.Port)
		}
	}
	if port <= 0 {
		port = 18888
	}
	return buildDualStackEndpoint(extIP, extIPv6, port, nodeID)
}

func buildEndpoint(externalIP string, port int32, nodeID []byte) *corepb.Endpoint {
	return buildDualStackEndpoint(externalIP, "", port, nodeID)
}

func buildDualStackEndpoint(externalIP, externalIPv6 string, port int32, nodeID []byte) *corepb.Endpoint {
	ep := &corepb.Endpoint{
		Port:   port,
		NodeId: append([]byte(nil), nodeID...),
	}
	ipStr := strings.TrimSpace(externalIP)
	ipStr = strings.TrimSuffix(strings.TrimPrefix(ipStr, "["), "]")
	if ip := net.ParseIP(ipStr); ip != nil {
		if ip.To4() != nil {
			ep.Address = []byte(ipStr)
		} else {
			ep.AddressIpv6 = []byte(ipStr)
		}
	} else if ipStr != "" {
		ep.Address = []byte(ipStr)
	}
	v6Str := strings.TrimSpace(externalIPv6)
	v6Str = strings.TrimSuffix(strings.TrimPrefix(v6Str, "["), "]")
	if ip6 := net.ParseIP(v6Str); ip6 != nil && ip6.To4() == nil && len(ep.AddressIpv6) == 0 {
		ep.AddressIpv6 = []byte(ip6.String())
	}
	return ep
}

// Peers returns a snapshot of all connected peers.
func (s *Server) Peers() []*Peer {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*Peer, 0, len(s.peers))
	for _, p := range s.peers {
		result = append(result, p)
	}
	return result
}

// AddPeer dials a remote address and adds the peer. Subject to the per-addr
// dial throttle: returns errDialThrottled (a sentinel callers may swallow) if
// a dial to addr was started in the past DialThrottleInterval.
func (s *Server) AddPeer(addr string) error {
	return s.addPeer(addr, false)
}

func (s *Server) addPeer(addr string, autoDial bool) error {
	select {
	case <-s.quit:
		return net.ErrClosed
	default:
	}
	// Discovery reports the same reachable nodes repeatedly. Avoid a TCP dial
	// and libp2p handshake when the exact endpoint is already connected or the
	// peer set is full; addPeerConn repeats both checks to close the race with a
	// concurrent inbound/outbound handshake.
	s.mu.RLock()
	full := s.occupiedLocked() >= s.peerLimitForAddrLocked(addr) || (autoDial && s.autoOutboundAtLimitLocked(addr))
	connected := s.isAddrConnectedLocked(addr)
	limited := autoDial || s.isSeedNode(addr)
	policyErr := s.dialPolicyLocked(addr, limited)
	s.mu.RUnlock()
	if full {
		return errPeerCapacity
	}
	if connected {
		return errAlreadyConnected
	}
	if policyErr != nil {
		return policyErr
	}
	if s.applicationPeerRejected(addr, time.Now()) {
		return errApplicationPeerRejected
	}
	if !s.config.EnableIPv6 && isIPv6HostPort(addr) {
		return fmt.Errorf("ipv6 disabled for peer %s", addr)
	}
	if s.dialLimiter != nil && !s.dialLimiter.Allow(addr) {
		return errDialThrottled
	}

	s.dialMu.Lock()
	if s.dialStopped {
		s.dialMu.Unlock()
		return net.ErrClosed
	}
	s.dialWG.Add(1)
	s.dialMu.Unlock()
	defer s.dialWG.Done()

	baseCtx := s.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	// Control runs after DNS resolution and before connect, including the
	// alternate address family raced by net.Dialer.
	res := &dialReservation{keys: make(map[string]bool)}
	defer s.releaseDial(res)
	dialer := &net.Dialer{Timeout: s.config.DialTimeout, Control: func(_, resolved string, _ syscall.RawConn) error {
		return s.reserveDial(res, resolved, limited)
	}}
	conn, err := dialer.DialContext(baseCtx, s.tcpNetwork(), addr)
	if err != nil {
		if baseCtx.Err() != nil {
			return net.ErrClosed
		}
		return err
	}
	if err := s.setupPeer(conn, addr, false, autoDial, res); err != nil {
		conn.Close()
		return err
	}
	return nil
}

// enqueueDial submits an outbound dial target to the server's bounded,
// deduplicated async dial pool. Returns immediately so callers (such as UDP
// discovery packet workers) never block on TCP connect or handshake I/O.
func (s *Server) enqueueDial(addr string, autoDial bool, logLabel string) bool {
	if s == nil || addr == "" || !s.allowCandidate(addr, autoDial) {
		return false
	}
	select {
	case <-s.quit:
		return false
	default:
	}
	canon := canonicalPeerAddr(addr)
	if canon == "" {
		return false
	}

	s.dialMu.Lock()
	if s.dialStopped {
		s.dialMu.Unlock()
		return false
	}
	if s.dialPending == nil {
		s.dialPending = make(map[string]struct{})
	}
	if _, exists := s.dialPending[canon]; exists {
		if !autoDial {
			for i := range s.dialQueue {
				if canonicalPeerAddr(s.dialQueue[i].addr) == canon {
					s.dialQueue[i].autoDial = false
					s.dialQueue[i].logLabel = logLabel
					break
				}
			}
		}
		s.dialMu.Unlock()
		return false
	}
	if len(s.dialQueue) >= maxDialQueueSize {
		if autoDial {
			s.dialMu.Unlock()
			return false
		}
		// Explicit ActiveNodes/SeedNodes can evict the newest background discovery
		// dial entry so operator-configured peers are never starved by a flood.
		evictedIdx := -1
		for i := len(s.dialQueue) - 1; i >= 0; i-- {
			if s.dialQueue[i].autoDial {
				evictedIdx = i
				break
			}
		}
		if evictedIdx < 0 {
			s.dialMu.Unlock()
			return false
		}
		evictedCanon := canonicalPeerAddr(s.dialQueue[evictedIdx].addr)
		delete(s.dialPending, evictedCanon)
		copy(s.dialQueue[evictedIdx:], s.dialQueue[evictedIdx+1:])
		s.dialQueue[len(s.dialQueue)-1] = dialTask{}
		s.dialQueue = s.dialQueue[:len(s.dialQueue)-1]
	}

	task := dialTask{addr: addr, autoDial: autoDial, logLabel: logLabel}
	if !autoDial {
		s.dialQueue = append(s.dialQueue, dialTask{})
		copy(s.dialQueue[1:], s.dialQueue)
		s.dialQueue[0] = task
	} else {
		s.dialQueue = append(s.dialQueue, task)
	}
	s.dialPending[canon] = struct{}{}
	if s.dialWorkers < maxDialWorkers {
		s.dialWorkers++
		s.dialWG.Add(1)
		go s.dialWorkerLoop()
	}
	s.dialMu.Unlock()
	return true
}

func (s *Server) dialWorkerLoop() {
	defer s.dialWG.Done()
	for {
		s.dialMu.Lock()
		if s.dialStopped || len(s.dialQueue) == 0 {
			s.dialWorkers--
			s.dialMu.Unlock()
			return
		}
		task := s.dialQueue[0]
		copy(s.dialQueue, s.dialQueue[1:])
		s.dialQueue[len(s.dialQueue)-1] = dialTask{}
		s.dialQueue = s.dialQueue[:len(s.dialQueue)-1]
		s.dialMu.Unlock()

		err := s.addPeer(task.addr, task.autoDial)

		canon := canonicalPeerAddr(task.addr)
		s.dialMu.Lock()
		if s.dialPending != nil {
			delete(s.dialPending, canon)
		}
		s.dialMu.Unlock()

		if err != nil &&
			!errors.Is(err, errDialThrottled) &&
			!errors.Is(err, errIPBanned) && !errors.Is(err, errTooManyFromSameIP) &&
			!errors.Is(err, errAlreadyConnected) &&
			!errors.Is(err, errApplicationPeerRejected) &&
			!errors.Is(err, errPeerCapacity) &&
			!errors.Is(err, net.ErrClosed) &&
			!errors.Is(err, context.Canceled) {
			log.Debug(task.logLabel, "addr", task.addr, "err", err)
		}
	}
}

// AddDiscoveredPeer queues a candidate reported by UDP discovery onto the
// server's bounded async dial pool. Never blocks UDP discovery packet workers
// on TCP connect or handshake I/O.
func (s *Server) AddDiscoveredPeer(addr string) {
	if s == nil || addr == "" || !s.allowCandidate(addr, true) {
		return
	}
	select {
	case <-s.quit:
		return
	default:
	}
	if s.detector != nil {
		s.detector.AddCandidates([]string{addr})
	}
	s.enqueueDial(addr, true, "Discovery peer dial failed")
}

// performLibp2pHandshake runs the libp2p handshake (or answers a STATUS probe on
// inbound connections). On success, the conn is ready for application-layer
// messages and compression matches SupportCompress(s.config.Version, peerHello.Version).
func (s *Server) performLibp2pHandshake(conn net.Conn, id string, inbound bool) (*p2ppb.HelloMessage, error) {
	// Deadline so a hung peer can't stall us forever.
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	defer conn.SetDeadline(time.Time{}) //nolint:errcheck

	localEP := s.LocalEndpoint()

	if !inbound {
		// Active/outbound side initiates with HANDSHAKE_HELLO.
		hello := BuildHelloMessageWithVersion(localEP, s.config.NetworkID, s.config.Version, DisconnectCodeNormal)
		helloPayload, err := EncodeHello(hello)
		if err != nil {
			return nil, fmt.Errorf("encode hello: %w", err)
		}
		if err := WriteMsg(conn, MsgLibp2pHello, helloPayload); err != nil {
			return nil, fmt.Errorf("send hello: %w", err)
		}
		TCPTraffic.AddOut(varint32Size(uint32(1+len(helloPayload))) + 1 + len(helloPayload))

		// Read peer's response — must be either HANDSHAKE_HELLO or DISCONNECT.
		code, payload, err := ReadMsgLimit(conn, MaxHandshakeMessageSize)
		if err != nil {
			return nil, fmt.Errorf("read hello: %w", err)
		}
		TCPTraffic.AddIn(varint32Size(uint32(1+len(payload))) + 1 + len(payload))
		if code == MsgLibp2pDisconnect {
			dm, _ := ParseDisconnect(payload)
			reason := p2ppb.DisconnectReason_UNKNOWN
			if dm != nil {
				reason = dm.Reason
			}
			if reason == p2ppb.DisconnectReason_RECENT_DISCONNECT && s.dialLimiter != nil {
				s.dialLimiter.recordRejection(id)
			}
			return nil, fmt.Errorf("peer sent disconnect: %v", reason)
		}
		if code != MsgLibp2pHello {
			_ = writeDisconnectFrame(conn, false, p2ppb.DisconnectReason_BAD_PROTOCOL)
			return nil, fmt.Errorf("expected HELLO, got code %#x", code)
		}
		peerHello, err := ParseHello(payload)
		if err != nil {
			return nil, fmt.Errorf("parse hello: %w", err)
		}
		reason := ValidateHello(peerHello, s.config.NetworkID, s.config.Version, time.Now())
		if reason != p2ppb.DisconnectReason_PEER_QUITING { // 0 = accept
			if reason == p2ppb.DisconnectReason_RECENT_DISCONNECT && s.dialLimiter != nil {
				s.dialLimiter.recordRejection(id)
			}
			if peerHello.Code == DisconnectCodeNormal {
				dm := BuildDisconnect(reason)
				body, _ := EncodeDisconnect(dm)
				if werr := WriteMsg(conn, MsgLibp2pDisconnect, body); werr == nil {
					TCPTraffic.AddOut(varint32Size(uint32(1+len(body))) + 1 + len(body))
				}
			}
			return nil, fmt.Errorf("reject peer: %v", reason)
		}
		return peerHello, nil
	}

	// Passive/inbound side waits for the initiator's first libp2p control frame
	// (HANDSHAKE_HELLO 0xFD or STATUS 0xFC), matching libp2p:2.2.9 HandshakeService.
	code, payload, err := ReadMsgLimit(conn, MaxHandshakeMessageSize)
	if err != nil {
		return nil, fmt.Errorf("read inbound handshake: %w", err)
	}
	TCPTraffic.AddIn(varint32Size(uint32(1+len(payload))) + 1 + len(payload))
	if code == MsgLibp2pStatus {
		st, err := ParseStatus(payload)
		if err != nil {
			return nil, fmt.Errorf("parse status: %w", err)
		}
		if !ValidateStatus(st) {
			return nil, fmt.Errorf("invalid status sender endpoint")
		}
		s.mu.RLock()
		curConn := int32(len(s.peers))
		s.mu.RUnlock()
		resp := BuildStatusMessage(localEP, s.config.NetworkID, int32(s.config.MaxPeers), curConn)
		respPayload, err := EncodeStatus(resp)
		if err != nil {
			return nil, fmt.Errorf("encode status: %w", err)
		}
		if err := WriteMsg(conn, MsgLibp2pStatus, respPayload); err != nil {
			return nil, fmt.Errorf("send status: %w", err)
		}
		TCPTraffic.AddOut(varint32Size(uint32(1+len(respPayload))) + 1 + len(respPayload))
		return nil, errStatusProbeHandled
	}
	if code == MsgLibp2pDisconnect {
		dm, _ := ParseDisconnect(payload)
		reason := p2ppb.DisconnectReason_UNKNOWN
		if dm != nil {
			reason = dm.Reason
		}
		return nil, fmt.Errorf("peer sent disconnect: %v", reason)
	}
	if code != MsgLibp2pHello {
		_ = writeDisconnectFrame(conn, false, p2ppb.DisconnectReason_BAD_PROTOCOL)
		return nil, fmt.Errorf("expected HELLO or STATUS, got code %#x", code)
	}
	peerHello, err := ParseHello(payload)
	if err != nil {
		return nil, fmt.Errorf("parse hello: %w", err)
	}

	sendHelloReply := func(discCode int32) {
		reply := BuildHelloMessageWithVersion(localEP, s.config.NetworkID, s.config.Version, discCode)
		reply.Timestamp = peerHello.Timestamp
		if replyBytes, err := EncodeHello(reply); err == nil {
			if werr := WriteMsg(conn, MsgLibp2pHello, replyBytes); werr == nil {
				TCPTraffic.AddOut(varint32Size(uint32(1+len(replyBytes))) + 1 + len(replyBytes))
			}
		}
	}

	reason := ValidateHello(peerHello, s.config.NetworkID, s.config.Version, time.Now())
	if reason != p2ppb.DisconnectReason_PEER_QUITING {
		if peerHello.Code == DisconnectCodeNormal {
			sendHelloReply(ReasonToDisconnectCode(reason))
		}
		return nil, fmt.Errorf("reject peer: %v", reason)
	}

	remoteNodeID := helloNodeIDKey(peerHello)
	if remoteNodeID != "" && remoteNodeID == nodeIDKey(s.config.NodeID) {
		sendHelloReply(DisconnectCodeDuplicatePeer)
		return nil, errDuplicatePeer
	}

	remoteHost := connectionHost(conn, id)
	trusted := s.isTrustedHost(remoteHost)
	now := time.Now()
	s.mu.RLock()
	var admitErr error
	var admitDiscCode int32
	select {
	case <-s.quit:
		admitErr = net.ErrClosed
	default:
		switch {
		case !trusted && s.isIPBannedLocked(remoteHost, now):
			admitErr = errIPBanned
			admitDiscCode = DisconnectCodeTimeBanned
		case s.occupiedLocked() >= s.inboundPeerLimitLocked(id, trusted):
			admitErr = errPeerCapacity
			admitDiscCode = DisconnectCodeTooManyPeers
		case s.peers[id] != nil || s.startingPeers[id] != nil:
			admitErr = errDuplicatePeer
			admitDiscCode = DisconnectCodeDuplicatePeer
		case remoteNodeID != "" && s.peerNodeIDs[remoteNodeID] != "" && !s.canEvictDuplicateNodeIDLocked(s.peerNodeIDs[remoteNodeID], trusted):
			admitErr = errDuplicatePeer
			admitDiscCode = DisconnectCodeDuplicatePeer
		case !trusted && remoteHost != "" && s.countFromIPLocked(remoteHost) >= s.config.MaxConnectionsWithSameIP:
			admitErr = errTooManyFromSameIP
			admitDiscCode = DisconnectCodeMaxConnectionsSameIP
		}
	}
	s.mu.RUnlock()
	if admitErr != nil {
		if admitDiscCode != 0 {
			sendHelloReply(admitDiscCode)
		}
		return nil, admitErr
	}

	reply := BuildHelloMessageWithVersion(localEP, s.config.NetworkID, s.config.Version, DisconnectCodeNormal)
	reply.Timestamp = peerHello.Timestamp
	replyBytes, err := EncodeHello(reply)
	if err != nil {
		return nil, fmt.Errorf("encode hello: %w", err)
	}
	if err := WriteMsg(conn, MsgLibp2pHello, replyBytes); err != nil {
		return nil, fmt.Errorf("send hello: %w", err)
	}
	TCPTraffic.AddOut(varint32Size(uint32(1+len(replyBytes))) + 1 + len(replyBytes))
	return peerHello, nil
}

func (s *Server) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
	backoff := 50 * time.Millisecond
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return
			default:
				log.Warn("P2P accept error", "err", err)
				select {
				case <-time.After(backoff):
				case <-s.quit:
					return
				}
				if backoff < time.Second {
					backoff *= 2
					if backoff > time.Second {
						backoff = time.Second
					}
				}
				continue
			}
		}
		backoff = 50 * time.Millisecond

		remoteHost := ""
		if conn.RemoteAddr() != nil {
			remoteHost, _, _ = net.SplitHostPort(conn.RemoteAddr().String())
		}
		ipKey := ipLimitKey(remoteHost)
		trusted := s.isTrustedHost(remoteHost)
		if !trusted && ipKey != "" {
			now := time.Now()
			s.mu.Lock()
			if s.isIPBannedLocked(remoteHost, now) {
				s.mu.Unlock()
				// Reject banned IPs immediately before reading any bytes or
				// occupying a pending handshake slot (Zellic 3.5 / libp2p 2.3.0).
				s.sendPreHandshakeRejection(conn, DisconnectCodeTimeBanned)
				continue
			}
			cur := s.inboundHandshakes[ipKey]
			if cur >= maxInboundHandshakesPerIP {
				s.mu.Unlock()
				s.sendPreHandshakeRejection(conn, DisconnectCodeMaxConnectionsSameIP)
				continue
			}
			s.inboundHandshakes[ipKey] = cur + 1
			s.mu.Unlock()
		}

		sem := s.inboundSem
		admitted := false
		select {
		case s.inboundSem <- struct{}{}:
			admitted = true
		case <-s.quit:
			if !trusted && ipKey != "" {
				s.releaseInboundHandshakeSlot(ipKey)
			}
			conn.Close()
			return
		default:
			if trusted && s.trustedInboundSem != nil {
				select {
				case s.trustedInboundSem <- struct{}{}:
					sem = s.trustedInboundSem
					admitted = true
				case <-s.quit:
					conn.Close()
					return
				default:
				}
			}
		}
		if !admitted {
			if !trusted && ipKey != "" {
				s.releaseInboundHandshakeSlot(ipKey)
			}
			log.Debug("Too many concurrent inbound handshakes, dropping", "addr", conn.RemoteAddr().String())
			s.sendPreHandshakeRejection(conn, DisconnectCodeTooManyPeers)
			continue
		}
		s.wg.Add(1)
		go func(c net.Conn, key string, skipSlot bool, usedSem chan struct{}) {
			defer s.wg.Done()
			defer func() { <-usedSem }()
			if !skipSlot && key != "" {
				defer s.releaseInboundHandshakeSlot(key)
			}
			addr := c.RemoteAddr().String()
			if err := s.addPeerConn(c, addr, true); err != nil {
				if !errors.Is(err, errStatusProbeHandled) {
					log.Debug("Peer rejected", "addr", addr, "err", err)
				}
				c.Close()
			}
		}(conn, ipKey, trusted, sem)
	}
}

// sendPreHandshakeRejection writes a bounded HelloMessage(DisconnectCode) to an
// unauthenticated rejected socket without reading any bytes from it, then closes
// the socket (matching libp2p 2.3.0 P2pChannelInitializer.sendRejection).
func (s *Server) sendPreHandshakeRejection(conn net.Conn, code int32) {
	if conn == nil {
		return
	}
	if s == nil || s.rejectWriteSem == nil {
		_ = conn.Close()
		return
	}
	select {
	case s.rejectWriteSem <- struct{}{}:
	default:
		_ = conn.Close()
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() { <-s.rejectWriteSem }()
		defer conn.Close()
		_ = conn.SetWriteDeadline(time.Now().Add(rejectWriteTimeout))
		reply := BuildHelloMessageWithVersion(s.LocalEndpoint(), s.config.NetworkID, s.config.Version, code)
		if payload, err := EncodeHello(reply); err == nil {
			if err := WriteMsg(conn, MsgLibp2pHello, payload); err == nil {
				TCPTraffic.AddOut(varint32Size(uint32(1+len(payload))) + 1 + len(payload))
			}
		}
	}()
}

func (s *Server) releaseInboundHandshakeSlot(ipKey string) {
	s.mu.Lock()
	if cur := s.inboundHandshakes[ipKey]; cur <= 1 {
		delete(s.inboundHandshakes, ipKey)
	} else {
		s.inboundHandshakes[ipKey] = cur - 1
	}
	s.mu.Unlock()
}

func (s *Server) addPeerConn(conn net.Conn, id string, inbound bool) error {
	return s.addPeerConnWithAuto(conn, id, inbound, false)
}

func (s *Server) addPeerConnWithAuto(conn net.Conn, id string, inbound bool, autoDial bool) error {
	if inbound || conn == nil {
		return s.setupPeer(conn, id, inbound, autoDial, nil)
	}
	// A connected socket handed to us directly has no Dialer reservation.
	res := &dialReservation{keys: make(map[string]bool)}
	addr := id
	if conn.RemoteAddr() != nil {
		if _, _, err := net.SplitHostPort(conn.RemoteAddr().String()); err == nil {
			addr = conn.RemoteAddr().String()
		}
	}
	if err := s.reserveDial(res, addr, autoDial || s.isSeedNode(id)); err != nil {
		return err
	}
	defer s.releaseDial(res)
	return s.setupPeer(conn, id, inbound, autoDial, res)
}

func (s *Server) setupPeer(conn net.Conn, id string, inbound, autoDial bool, res *dialReservation) error {
	// Capacity + dedup + per-IP cap check BEFORE expensive handshake.
	// Inbound connections defer capacity/same-IP checks to performLibp2pHandshake
	// so STATUS probes still receive a response and rejected Hellos receive a
	// HelloMessage(DisconnectCode) matching libp2p:2.2.9.
	s.mu.Lock()
	select {
	case <-s.quit:
		s.mu.Unlock()
		return net.ErrClosed
	default:
	}
	if !inbound {
		if s.occupiedLocked() >= s.peerLimitForAddrLocked(id) || (autoDial && s.autoOutboundAtLimitLocked(id)) {
			s.mu.Unlock()
			return errPeerCapacity
		}
		if s.peers[id] != nil || s.startingPeers[id] != nil {
			s.mu.Unlock()
			return errDuplicatePeer
		}
	}
	s.connWG.Add(1)
	if s.handshakeConns == nil {
		s.handshakeConns = make(map[net.Conn]struct{})
	}
	s.handshakeConns[conn] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.handshakeConns, conn)
		s.mu.Unlock()
		s.connWG.Done()
	}()

	// Libp2p handshake on the raw conn — before peer is registered.
	var handshakeStart time.Time
	if !inbound {
		handshakeStart = time.Now()
	}
	remoteHost := connectionHost(conn, id)
	peerHello, err := s.performLibp2pHandshake(conn, id, inbound)
	trusted := s.isTrustedHost(remoteHost)
	if err != nil {
		if inbound && !trusted && !errors.Is(err, errStatusProbeHandled) && !s.isStopped() {
			s.BanIP(remoteHost, s.config.InboundBanDuration)
		}
		return err
	}
	var handshakeRTT time.Duration
	if !inbound {
		handshakeRTT = time.Since(handshakeStart)
	}
	compress := SupportCompress(s.config.Version, peerHello.Version)
	remoteNodeID := helloNodeIDKey(peerHello)
	if remoteNodeID != "" && remoteNodeID == nodeIDKey(s.config.NodeID) {
		_ = writeDisconnectFrame(conn, compress, p2ppb.DisconnectReason_DUPLICATE_PEER)
		return errDuplicatePeer
	}

	// Re-check capacity/dedup/per-IP under lock (another peer may have joined meanwhile).
	now := time.Now()
	var evictedPeer *Peer
	s.mu.Lock()
	// Atomically exchange this dial's reservation for a starting peer.
	s.releaseDialLocked(res)
	select {
	case <-s.quit:
		s.mu.Unlock()
		return net.ErrClosed
	default:
	}
	if !trusted && (inbound || autoDial || s.isSeedNode(id)) {
		if s.isIPBannedLocked(remoteHost, now) {
			s.mu.Unlock()
			_ = writeDisconnectFrame(conn, compress, p2ppb.DisconnectReason_RECENT_DISCONNECT)
			return errIPBanned
		}
		if s.countFromIPLocked(remoteHost) >= s.config.MaxConnectionsWithSameIP {
			s.mu.Unlock()
			_ = writeDisconnectFrame(conn, compress, p2ppb.DisconnectReason_TOO_MANY_PEERS_WITH_SAME_IP)
			return errTooManyFromSameIP
		}
	}
	if inbound {
		if s.occupiedLocked() >= s.inboundPeerLimitLocked(id, trusted) {
			s.mu.Unlock()
			_ = writeDisconnectFrame(conn, compress, p2ppb.DisconnectReason_TOO_MANY_PEERS)
			return errPeerCapacity
		}
	} else if s.occupiedLocked() >= s.peerLimitForAddrLocked(id) || (autoDial && s.autoOutboundAtLimitLocked(id)) {
		s.mu.Unlock()
		_ = writeDisconnectFrame(conn, compress, p2ppb.DisconnectReason_TOO_MANY_PEERS)
		return errPeerCapacity
	}
	if s.peers[id] != nil || s.startingPeers[id] != nil {
		s.mu.Unlock()
		_ = writeDisconnectFrame(conn, compress, p2ppb.DisconnectReason_DUPLICATE_PEER)
		return errDuplicatePeer
	}
	if existing, exists := s.peerNodeIDs[remoteNodeID]; remoteNodeID != "" && exists {
		if s.canEvictDuplicateNodeIDLocked(existing, !inbound || trusted) {
			evictedPeer = s.peers[existing]
			delete(s.peers, existing)
			delete(s.peerNodeIDs, remoteNodeID)
		} else {
			s.mu.Unlock()
			_ = writeDisconnectFrame(conn, compress, p2ppb.DisconnectReason_DUPLICATE_PEER)
			log.Info("Peer rejected duplicate node ID", "addr", id, "existing", existing)
			return errDuplicatePeer
		}
	}
	p := NewPeer(conn, id, inbound, s)
	p.peerWG = &s.peerWG
	if s.writeBudget != nil {
		p.budget = s.writeBudget
	}
	p.SetCompress(compress)
	if !inbound && handshakeRTT >= 0 {
		p.UpdateLatency(handshakeRTT)
	}
	p.remoteNodeID = remoteNodeID
	p.remoteListenAddr = applicationPeerAddress(p, peerHello.GetFrom())
	s.startingPeers[id] = p
	if remoteNodeID != "" {
		s.peerNodeIDs[remoteNodeID] = id
	}
	delete(s.handshakeConns, conn)
	s.mu.Unlock()

	if evictedPeer != nil {
		// Join the bounded goodbye at shutdown without holding up registration.
		s.peerWG.Add(1)
		go func() {
			defer s.peerWG.Done()
			evictedPeer.GoodbyeAndClose(p2ppb.DisconnectReason_DUPLICATE_PEER)
		}()
	}
	// Register peer with handler BEFORE starting read/write/keepalive goroutines so early
	// MsgHello or immediate EOF cannot race ahead of OnPeerConnected.
	s.handler.OnPeerConnected(p)
	s.mu.Lock()
	delete(s.startingPeers, id)
	p.Start()
	if !p.started.Load() {
		delete(s.peerNodeIDs, remoteNodeID)
		s.mu.Unlock()
		// A callback may close the peer. No read loop will balance it.
		p.disconnect()
		return net.ErrClosed
	}
	s.peers[id] = p
	s.mu.Unlock()
	return nil
}

func (s *Server) canEvictDuplicateNodeIDLocked(existingID string, incomingPrefer bool) bool {
	if !incomingPrefer || existingID == "" {
		return false
	}
	ep := s.peers[existingID]
	if ep == nil || !ep.Inbound() {
		return false
	}
	return !s.IsTrustedPeer(ep)
}

func normalizeHost(entry string) string {
	s := strings.TrimSpace(entry)
	if s == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		s = host
	}
	s = strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
	if addr, err := netip.ParseAddr(s); err == nil {
		// Strip IPv6 scope/zone identifiers and normalize IPv4-mapped IPv6
		// (::ffff:a.b.c.d -> a.b.c.d) so scoped/mapped forms cannot bypass limits.
		return addr.WithZone("").Unmap().String()
	}
	return strings.ToLower(s)
}

func ipLimitKey(host string) string {
	norm := normalizeHost(host)
	if norm == "" {
		return ""
	}
	addr, err := netip.ParseAddr(norm)
	if err != nil {
		return norm
	}
	addr = addr.WithZone("").Unmap()
	if addr.Is4() {
		return addr.String()
	}
	prefix, err := addr.Prefix(64)
	if err != nil {
		return addr.String()
	}
	return prefix.String()
}

func quarantineKey(addr string) string {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return ""
	}
	host, portText, err := net.SplitHostPort(trimmed)
	if err != nil {
		return ipLimitKey(trimmed)
	}
	key := ipLimitKey(host)
	if key == "" {
		return trimmed
	}
	return key + ":" + portText
}

func canonicalPeerAddr(addr string) string {
	host, portText, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return strings.TrimSpace(addr)
	}
	nh := normalizeHost(host)
	if nh == "" {
		return strings.TrimSpace(addr)
	}
	return net.JoinHostPort(nh, portText)
}

func (s *Server) isTrustedHost(host string) bool {
	if s == nil || host == "" {
		return false
	}
	norm := normalizeHost(host)
	if norm == "" {
		return false
	}
	s.trustMu.RLock()
	_, ok := s.trustedHosts[norm]
	if !ok && s.dynamicTrustedHosts != nil {
		_, ok = s.dynamicTrustedHosts[norm]
	}
	s.trustMu.RUnlock()
	return ok
}

// AddTrustedHost dynamically adds an IP/host to the server's trusted host set
// (used by authenticated SR Fast-Forward handshakes).
func (s *Server) AddTrustedHost(host string) {
	if s == nil || host == "" {
		return
	}
	norm := normalizeHost(host)
	if norm == "" {
		return
	}
	s.trustMu.Lock()
	if s.dynamicTrustedHosts == nil {
		s.dynamicTrustedHosts = make(map[string]struct{})
	}
	if _, exists := s.dynamicTrustedHosts[norm]; !exists && len(s.dynamicTrustedHosts) >= maxDynamicTrustedHosts {
		for k := range s.dynamicTrustedHosts {
			delete(s.dynamicTrustedHosts, k)
			break
		}
	}
	s.dynamicTrustedHosts[norm] = struct{}{}
	s.trustMu.Unlock()
}

// RemoveTrustedHost revokes a dynamically added trusted host (without removing
// operator-configured TrustIPs/PassiveNodes/ActiveNodes).
func (s *Server) RemoveTrustedHost(host string) {
	if s == nil || host == "" {
		return
	}
	norm := normalizeHost(host)
	if norm == "" {
		return
	}
	s.trustMu.Lock()
	delete(s.dynamicTrustedHosts, norm)
	s.trustMu.Unlock()
}

// SetDynamicActiveNodes replaces the dynamic outbound active-node list (used by
// RelayService to add/remove FastForwardNodes based on active-witness and
// BackupManager Master/Slave status without mutating operator config).
func (s *Server) SetDynamicActiveNodes(nodes []string) {
	if s == nil {
		return
	}
	cleaned := make([]string, 0, len(nodes))
	seen := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		n = strings.TrimSpace(n)
		if n == "" {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		cleaned = append(cleaned, n)
	}
	s.trustMu.Lock()
	s.dynamicActiveNodes = cleaned
	s.trustMu.Unlock()
	if len(cleaned) > 0 && s.maintainCh != nil {
		select {
		case s.maintainCh <- struct{}{}:
		default:
		}
	}
}

func (s *Server) activeNodesSnapshot() []string {
	if s == nil {
		return nil
	}
	s.trustMu.RLock()
	dyn := s.dynamicActiveNodes
	if len(dyn) == 0 {
		s.trustMu.RUnlock()
		return s.config.ActiveNodes
	}
	out := make([]string, 0, len(s.config.ActiveNodes)+len(dyn))
	out = append(out, s.config.ActiveNodes...)
	out = append(out, dyn...)
	s.trustMu.RUnlock()
	return out
}

// BanIP records a temporary handshake and automatic dial ban for host (no-op for trusted
// hosts or non-positive durations).
func (s *Server) BanIP(host string, dur time.Duration) {
	if s == nil || dur <= 0 {
		return
	}
	norm := normalizeHost(host)
	if norm == "" || s.isTrustedHost(norm) {
		return
	}
	s.mu.Lock()
	s.banIPLocked(norm, time.Now().Add(dur))
	s.mu.Unlock()
}

func (s *Server) banIPLocked(normHost string, until time.Time) {
	key := ipLimitKey(normHost)
	if key == "" {
		return
	}
	if s.bannedNodes == nil {
		s.bannedNodes = make(map[string]time.Time)
	}
	now := time.Now()
	if len(s.bannedNodes) >= maxBannedNodes {
		for k, exp := range s.bannedNodes {
			if !now.Before(exp) {
				delete(s.bannedNodes, k)
			}
		}
		if len(s.bannedNodes) >= maxBannedNodes {
			var oldestKey string
			var oldestExp time.Time
			for k, exp := range s.bannedNodes {
				if oldestKey == "" || exp.Before(oldestExp) {
					oldestKey = k
					oldestExp = exp
				}
			}
			if oldestKey != "" {
				delete(s.bannedNodes, oldestKey)
			}
		}
	}
	if cur, ok := s.bannedNodes[key]; !ok || until.After(cur) {
		s.bannedNodes[key] = until
	}
}

func (s *Server) isIPBannedLocked(host string, now time.Time) bool {
	key := ipLimitKey(host)
	if key == "" || len(s.bannedNodes) == 0 {
		return false
	}
	exp, ok := s.bannedNodes[key]
	if !ok {
		return false
	}
	return now.Before(exp)
}

// peerLimitForAddrLocked reserves one connection slot for every distinct,
// valid explicit seed or active node that is not connected yet. Non-seed
// discovery and cache dials therefore cannot crowd operator-supplied peers out
// during the concurrent startup dial burst. The caller must hold s.mu for reading.
func (s *Server) isSeedNode(addr string) bool {
	if s == nil || addr == "" {
		return false
	}
	canon := canonicalPeerAddr(addr)
	for _, seed := range s.config.SeedNodes {
		if canonicalPeerAddr(seed) == canon {
			return true
		}
	}
	return false
}

func (s *Server) isActiveOrSeedNode(addr string) bool {
	if s.isSeedNode(addr) {
		return true
	}
	if s == nil || addr == "" {
		return false
	}
	canon := canonicalPeerAddr(addr)
	for _, active := range s.activeNodesSnapshot() {
		if canonicalPeerAddr(active) == canon {
			return true
		}
	}
	return false
}

func (s *Server) isAddrConnectedLocked(addr string) bool {
	if addr == "" {
		return false
	}
	if s.peers[addr] != nil || s.startingPeers[addr] != nil {
		return true
	}
	canon := canonicalPeerAddr(addr)
	for id, p := range s.admittedLocked {
		if canonicalPeerAddr(id) == canon {
			return true
		}
		if p != nil && p.remoteListenAddr != "" && canonicalPeerAddr(p.remoteListenAddr) == canon {
			return true
		}
	}
	return false
}

func (s *Server) missingConfiguredSlotCountLocked() int {
	missing := 0
	activeNodes := s.activeNodesSnapshot()
	seen := make(map[string]struct{}, len(s.config.SeedNodes)+len(activeNodes))
	for _, group := range [][]string{s.config.SeedNodes, activeNodes} {
		for _, candidate := range group {
			if !validCachedPeerAddress(candidate) || s.isLocalLocked(candidate) {
				continue
			}
			canon := canonicalPeerAddr(candidate)
			if _, duplicate := seen[canon]; duplicate {
				continue
			}
			seen[canon] = struct{}{}
			if !s.isAddrConnectedLocked(candidate) {
				missing++
			}
		}
	}
	return missing
}

func (s *Server) peerLimitForAddrLocked(addr string) int {
	limit := s.config.MaxPeers
	if limit <= 0 {
		return 0
	}
	if s.isActiveOrSeedNode(addr) {
		return limit
	}

	missing := s.missingConfiguredSlotCountLocked()
	if limit > 1 && missing > limit/2 {
		missing = limit / 2
	}
	if missing >= limit {
		return 0
	}
	return limit - missing
}

func (s *Server) outboundPeerCountLocked() int {
	outbound := 0
	for _, p := range s.admittedLocked {
		if p != nil && !p.Inbound() {
			outbound++
		}
	}
	return outbound
}

// autoOutboundAtLimitLocked reports whether automatic outbound dials for addr
// should stop so inbound peer slots remain open. Explicit ActiveNodes and
// SeedNodes are exempt so operator-configured peers always connect up to MaxPeers.
// The caller must hold s.mu for reading.
func (s *Server) autoOutboundAtLimitLocked(addr string) bool {
	if s.config.MaxOutboundPeers <= 0 || s.isActiveOrSeedNode(addr) {
		return false
	}
	return s.outboundPeerCountLocked() >= s.config.MaxOutboundPeers
}

func (s *Server) inboundPeerLimitLocked(addr string, trusted bool) int {
	limit := s.config.MaxPeers
	if limit <= 0 {
		return 0
	}
	if trusted {
		return limit
	}

	missing := s.missingConfiguredSlotCountLocked()
	if limit > 1 && missing > limit/2 {
		missing = limit / 2
	}
	reserved := 0
	if s.config.MinActiveConnections > 0 {
		outbound := s.outboundPeerCountLocked()
		if s.config.MinActiveConnections > outbound {
			reserved = s.config.MinActiveConnections - outbound
		}
	}
	if missing > reserved {
		reserved = missing
	}
	if reserved >= limit {
		return 0
	}
	return limit - reserved
}

// RememberApplicationPeer persists a peer only after the caller has completed
// the TRON application Hello and established that the peer can serve the
// caller's current chain range. A successful libp2p handshake alone is not a
// useful cache admission signal: pruned mainnet nodes can accept the transport
// connection while being unable to serve an early syncing node.
//
// Outbound peers keep the exact endpoint that was successfully dialled. For an
// inbound peer, the TCP source port is ephemeral, so combine the observed
// source IP with the listening port advertised in its application Hello.
func (s *Server) RememberApplicationPeer(peer *Peer, from *corepb.Endpoint) {
	if addr := applicationPeerAddress(peer, from); addr != "" {
		s.rememberPeer(addr)
	}
}

// ForgetApplicationPeer evicts an endpoint that failed mutual application
// compatibility after it had previously reached the durable cache.
func (s *Server) ForgetApplicationPeer(peer *Peer, from *corepb.Endpoint) {
	if s == nil {
		return
	}
	if addr := applicationPeerAddress(peer, from); addr != "" {
		if s.isActiveOrSeedNode(addr) {
			return
		}
		s.rejectApplicationPeer(addr, time.Now().Add(applicationPeerRejectCooldown))
		s.forgetPeer(addr)
	}
}

// QuarantineSyncPeer temporarily suppresses outbound reconnects to a non-seed/
// non-active peer that dropped a sync request before returning any chain
// inventory or block data. Explicit operator SeedNodes and ActiveNodes are exempt.
// Returns true if the endpoint was placed in quarantine.
func (s *Server) QuarantineSyncPeer(peer *Peer, from *corepb.Endpoint) bool {
	return s.quarantinePeerFor(peer, from, applicationPeerRejectCooldown)
}

// QuarantineDishonestSyncPeer suppresses outbound reconnects to a non-seed/
// non-active peer that sent dishonest sync inventory or invalid sync blocks
// for a longer cooldown so stub/bad peers do not repeatedly reclaim outbound
// slots every 30 minutes.
func (s *Server) QuarantineDishonestSyncPeer(peer *Peer, from *corepb.Endpoint) bool {
	return s.quarantinePeerFor(peer, from, dishonestPeerRejectCooldown)
}

func (s *Server) quarantinePeerFor(peer *Peer, from *corepb.Endpoint, cooldown time.Duration) bool {
	if s == nil || peer == nil {
		return false
	}
	addr := applicationPeerAddress(peer, from)
	if addr == "" || s.isActiveOrSeedNode(addr) {
		return false
	}
	s.rejectApplicationPeer(addr, time.Now().Add(cooldown))
	s.forgetPeer(addr)
	return true
}

func (s *Server) rejectApplicationPeer(addr string, until time.Time) {
	key := quarantineKey(addr)
	if key == "" {
		return
	}
	now := time.Now()
	s.peerCacheMu.Lock()
	if len(s.rejectedPeers) >= 256 {
		for k, exp := range s.rejectedPeers {
			if !now.Before(exp) {
				delete(s.rejectedPeers, k)
			}
		}
	}
	if len(s.rejectedPeers) >= maxRejectedPeers {
		var oldestKey string
		var oldestExp time.Time
		for k, exp := range s.rejectedPeers {
			if oldestKey == "" || exp.Before(oldestExp) {
				oldestKey = k
				oldestExp = exp
			}
		}
		if oldestKey != "" {
			delete(s.rejectedPeers, oldestKey)
		}
	}
	if cur, ok := s.rejectedPeers[key]; !ok || !now.Before(until) || until.After(cur) {
		s.rejectedPeers[key] = until
	}
	s.peerCacheMu.Unlock()
}

func (s *Server) applicationPeerRejected(addr string, now time.Time) bool {
	key := quarantineKey(addr)
	if key == "" {
		return false
	}
	s.peerCacheMu.Lock()
	defer s.peerCacheMu.Unlock()
	until, ok := s.rejectedPeers[key]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(s.rejectedPeers, key)
		return false
	}
	return true
}

func applicationPeerAddress(peer *Peer, from *corepb.Endpoint) string {
	if peer == nil {
		return ""
	}
	if !peer.Inbound() && validCachedPeerAddress(peer.ID()) {
		return peer.ID()
	}
	if from == nil || from.Port <= 0 || from.Port > 65535 {
		return ""
	}
	host, _, err := net.SplitHostPort(peer.ID())
	if err != nil || host == "" {
		return ""
	}
	addr := net.JoinHostPort(host, strconv.Itoa(int(from.Port)))
	if validCachedPeerAddress(addr) {
		return addr
	}
	return ""
}

// removePeer removes p from the map if it is still the registered instance
// (preventing stale disconnects from clobbering fast reconnects with the same
// remote host:port) and nudges the maintain loop to reconnect if needed.
func (s *Server) removePeer(p *Peer) {
	if p == nil {
		return
	}
	id := p.ID()
	s.mu.Lock()
	if cur := s.peers[id]; cur == p {
		if p.remoteNodeID != "" && s.peerNodeIDs[p.remoteNodeID] == id {
			delete(s.peerNodeIDs, p.remoteNodeID)
		}
		delete(s.peers, id)
	}
	stopping := false
	select {
	case <-s.quit:
		stopping = true
	default:
	}
	if !stopping && s.config.InboundBanDuration > 0 {
		host := normalizeHost(id)
		if p.conn != nil && p.conn.RemoteAddr() != nil {
			if rh := normalizeHost(p.conn.RemoteAddr().String()); rh != "" {
				host = rh
			}
		}
		if host != "" && !s.isTrustedHost(host) {
			s.banIPLocked(host, time.Now().Add(s.config.InboundBanDuration))
		}
	}
	s.mu.Unlock()
	// Non-blocking send: if a signal is already pending, skip.
	select {
	case s.maintainCh <- struct{}{}:
	default:
	}
}

func nodeIDKey(id []byte) string {
	if len(id) == 0 {
		return ""
	}
	return hex.EncodeToString(id)
}

func helloNodeIDKey(hello *p2ppb.HelloMessage) string {
	if hello == nil || hello.From == nil {
		return ""
	}
	return nodeIDKey(hello.From.NodeId)
}

func writeDisconnectFrame(conn net.Conn, compress bool, reason p2ppb.DisconnectReason) error {
	if conn == nil {
		return nil
	}
	_ = conn.SetWriteDeadline(time.Now().Add(250 * time.Millisecond))
	dm := BuildDisconnect(reason)
	payload, err := EncodeDisconnect(dm)
	if err != nil {
		return err
	}
	if !compress {
		if err := WriteMsg(conn, MsgLibp2pDisconnect, payload); err != nil {
			return err
		}
		TCPTraffic.AddOut(varint32Size(uint32(1+len(payload))) + 1 + len(payload))
		return nil
	}
	body, err := WrapPostHandshake(MsgLibp2pDisconnect, payload)
	if err != nil {
		return err
	}
	if err := WriteFrameBody(conn, body); err != nil {
		return err
	}
	TCPTraffic.AddOut(varint32Size(uint32(len(body))) + len(body))
	return nil
}

func writePostHandshakeDisconnect(conn net.Conn, reason p2ppb.DisconnectReason) error {
	return writeDisconnectFrame(conn, true, reason)
}

// admittedLocked includes private reservations in capacity checks only.
func (s *Server) admittedLocked(yield func(string, *Peer) bool) {
	for _, peers := range []map[string]*Peer{s.peers, s.startingPeers} {
		for id, p := range peers {
			if !yield(id, p) {
				return
			}
		}
	}
}

func (s *Server) occupiedLocked() int { return len(s.peers) + len(s.startingPeers) }

func connectionHost(conn net.Conn, fallback string) string {
	if conn != nil && conn.RemoteAddr() != nil {
		if h, _, err := net.SplitHostPort(conn.RemoteAddr().String()); err == nil {
			return normalizeHost(h)
		}
	}
	return normalizeHost(fallback)
}

func (s *Server) countFromIPLocked(host string) int {
	key := ipLimitKey(host)
	if key == "" {
		return 0
	}
	count := s.dialingIPs[key]
	for id, p := range s.admittedLocked {
		if p != nil && ipLimitKey(connectionHost(p.conn, id)) == key {
			count++
		}
	}
	return count
}

// maintainLoop periodically reconnects to configured seed/bootstrap nodes when
// we are below capacity. Mirrors java-tron ConnPoolService.connect() +
// triggerConnect().
func (s *Server) maintainLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(maintainInterval)
	defer ticker.Stop()
	var evictCh <-chan time.Time
	if s.config.DisconnectionPolicy {
		interval := s.config.DisconnectCheckInterval
		if interval <= 0 {
			interval = defaultDisconnectCheckInterval
		}
		evictTicker := time.NewTicker(interval)
		defer evictTicker.Stop()
		evictCh = evictTicker.C
	}
	for {
		select {
		case <-s.quit:
			return
		case <-ticker.C:
			s.maintainPeers()
		case <-s.maintainCh:
			s.maintainPeers()
		case <-evictCh:
			s.evictRandomPeer()
		}
	}
}

// evictRandomPeer disconnects one random untrusted inbound
// peer when the connection pool is at or above MaxPeers. Mirrors libp2p
// ConnPoolService.check() + DisconnectReason.RANDOM_ELIMINATION.
func (s *Server) evictRandomPeer() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	if len(s.peers) < s.config.MaxPeers {
		s.mu.RUnlock()
		return false
	}
	var victims []*Peer
	for _, p := range s.peers {
		if p == nil || !p.Inbound() || s.IsTrustedPeer(p) {
			continue
		}
		victims = append(victims, p)
	}
	s.mu.RUnlock()
	if len(victims) == 0 {
		return false
	}
	victim := victims[randv2.IntN(len(victims))]
	log.Info("Disconnect with peer randomly", "peer", victim.ID())
	victim.GoodbyeAndClose(p2ppb.DisconnectReason_RANDOM_ELIMINATION)
	return true
}

// maintainPeers dials configured peers that are not yet connected, up to the
// currently available peer slots. BootstrapNodes are also direct TCP fallback
// candidates: relying on their UDP discovery replies alone can leave a freshly
// restarted node at zero peers indefinitely when UDP is filtered, even though
// the same bootstrap endpoints accept the TRON TCP handshake.
func (s *Server) maintainPeers() {
	s.maintainMu.Lock()
	defer s.maintainMu.Unlock()

	candidates := s.peerCandidates()
	if len(candidates) == 0 {
		return
	}
	s.mu.RLock()
	current := s.occupiedLocked()
	outbound := s.outboundPeerCountLocked()
	missingConfigured := s.missingConfiguredSlotCountLocked()
	connected := make(map[string]bool, len(s.peers)*2)
	for id, p := range s.admittedLocked {
		connected[id] = true
		if p != nil && p.remoteListenAddr != "" {
			connected[p.remoteListenAddr] = true
		}
	}
	s.mu.RUnlock()

	if current >= s.config.MaxPeers {
		return
	}

	remaining := s.config.MaxPeers - current
	autoOutboundRemaining := remaining
	if s.config.MaxOutboundPeers > 0 {
		if outbound >= s.config.MaxOutboundPeers {
			autoOutboundRemaining = 0
		} else if avail := s.config.MaxOutboundPeers - outbound; avail < autoOutboundRemaining {
			autoOutboundRemaining = avail
		}
	}
	if autoOutboundRemaining == 0 && missingConfigured == 0 {
		return
	}

	start := s.maintainPos % len(candidates)
	considered := 0
	walkedAuto := autoOutboundRemaining > 0
	for considered < len(candidates) && remaining > 0 {
		idx := (start + considered) % len(candidates)
		addr := candidates[idx]
		considered++
		if connected[addr] || !s.allowCandidate(addr, true) {
			continue
		}
		isExplicit := s.isActiveOrSeedNode(addr)
		if !isExplicit && autoOutboundRemaining == 0 {
			if missingConfigured == 0 {
				break
			}
			continue
		}
		remaining--
		if autoOutboundRemaining > 0 {
			autoOutboundRemaining--
		}
		if isExplicit && missingConfigured > 0 {
			missingConfigured--
		}
		s.enqueueDial(addr, !isExplicit, "Configured peer reconnect failed")
	}
	// A failed asynchronous dial still consumed this round's tentative slot.
	// Move the starting point past every candidate considered so a permanently
	// incompatible prefix cannot starve later bootstrap or cache fallbacks.
	if walkedAuto {
		s.maintainPos = (start + considered) % len(candidates)
	}
}

func (s *Server) cachedPeerSnapshot() []string {
	s.peerCacheMu.Lock()
	defer s.peerCacheMu.Unlock()
	return append([]string(nil), s.cachedPeers...)
}

// peerCandidates returns a deterministic, deduplicated reconnect order:
// operator-supplied active/seed peers, recently successful endpoints, detected
// peers, curated BootstrapNodes, and then a bounded sample of DNS tree peers.
func (s *Server) peerCandidates() []string {
	s.peerCacheMu.Lock()
	cached := append([]string(nil), s.cachedPeers...)
	dnsAddrs := append([]string(nil), s.dnsPeers...)
	s.peerCacheMu.Unlock()
	if len(dnsAddrs) > maxDNSConnectSample {
		dnsAddrs = dnsAddrs[:maxDNSConnectSample]
	}
	var detected []string
	if s.detector != nil {
		detected = s.detector.ConnectablePeers(s.config.MaxPeers)
	}
	activeNodes := s.activeNodesSnapshot()
	capacity := len(activeNodes) + len(s.config.SeedNodes) + len(cached) + len(detected) + len(s.config.BootstrapNodes) + len(dnsAddrs)
	out := make([]string, 0, capacity)
	seen := make(map[string]struct{}, capacity)
	for _, group := range [][]string{activeNodes, s.config.SeedNodes, cached, detected, s.config.BootstrapNodes, dnsAddrs} {
		for _, addr := range group {
			if _, ok := seen[addr]; ok {
				continue
			}
			seen[addr] = struct{}{}
			out = append(out, addr)
		}
	}
	return s.excludeLocal(out)
}

func validCachedPeerAddress(addr string) bool {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	port, err := strconv.Atoi(portText)
	return err == nil && port > 0 && port <= 65535
}

func loadPeerCache(path string) ([]string, error) {
	if path == "" {
		return nil, nil
	}
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()

	peers := make([]string, 0, maxPersistedPeers)
	seen := make(map[string]struct{}, maxPersistedPeers)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() && len(peers) < maxPersistedPeers {
		addr := strings.TrimSpace(scanner.Text())
		if !validCachedPeerAddress(addr) {
			continue
		}
		if _, ok := seen[addr]; ok {
			continue
		}
		seen[addr] = struct{}{}
		peers = append(peers, addr)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return peers, nil
}

func (s *Server) rememberPeer(addr string) {
	path := s.config.PeerCachePath
	if path == "" || !validCachedPeerAddress(addr) {
		return
	}

	s.peerCacheMu.Lock()
	peers := make([]string, 0, maxPersistedPeers)
	peers = append(peers, addr)
	for _, existing := range s.cachedPeers {
		if existing != addr && len(peers) < maxPersistedPeers {
			peers = append(peers, existing)
		}
	}
	s.cachedPeers = peers
	data := []byte(strings.Join(peers, "\n") + "\n")
	tmp := path + ".tmp"
	err := os.MkdirAll(filepath.Dir(path), 0o700)
	if err == nil {
		err = os.WriteFile(tmp, data, 0o600)
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	s.peerCacheMu.Unlock()

	if err != nil {
		log.Warn("Failed to persist P2P peer cache", "path", path, "err", err)
	}
}

func (s *Server) forgetPeer(addr string) {
	path := s.config.PeerCachePath
	if path == "" || !validCachedPeerAddress(addr) {
		return
	}

	s.peerCacheMu.Lock()
	peers := make([]string, 0, len(s.cachedPeers))
	removed := false
	for _, existing := range s.cachedPeers {
		if existing == addr {
			removed = true
			continue
		}
		peers = append(peers, existing)
	}
	if !removed {
		s.peerCacheMu.Unlock()
		return
	}
	s.cachedPeers = peers
	data := []byte(strings.Join(peers, "\n"))
	if len(data) > 0 {
		data = append(data, '\n')
	}
	tmp := path + ".tmp"
	err := os.WriteFile(tmp, data, 0o600)
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	s.peerCacheMu.Unlock()

	if err != nil {
		log.Warn("Failed to persist P2P peer cache eviction", "path", path, "err", err)
	}
}

// MaxPeers returns the configured peer pool capacity.
func (s *Server) MaxPeers() int {
	if s == nil {
		return 0
	}
	return s.config.MaxPeers
}

// MinActiveConnections returns the configured minimum reserved outbound peer slots.
func (s *Server) MinActiveConnections() int {
	if s == nil {
		return 0
	}
	return s.config.MinActiveConnections
}

// MaxOutboundPeers returns the configured automatic outbound peer cap (0 = uncapped up to MaxPeers).
func (s *Server) MaxOutboundPeers() int {
	if s == nil {
		return 0
	}
	return s.config.MaxOutboundPeers
}

// IsTrustedPeer reports trust granted by IP, passive or active configuration.
// Explicit seeds retain their outbound reservation but grant no host trust.
func (s *Server) IsTrustedPeer(p *Peer) bool {
	if s == nil || p == nil {
		return false
	}
	if s.isTrustedHost(connectionHost(p.conn, p.ID())) {
		return true
	}
	for _, active := range s.activeNodesSnapshot() {
		if canonicalPeerAddr(active) == canonicalPeerAddr(p.ID()) || (p.remoteListenAddr != "" && canonicalPeerAddr(active) == canonicalPeerAddr(p.remoteListenAddr)) {
			return true
		}
	}
	return false
}

// --- Server implements Handler to intercept disconnect events ---

func (s *Server) OnPeerConnected(p *Peer) {
	s.handler.OnPeerConnected(p)
}

func (s *Server) OnPeerDisconnected(p *Peer) {
	s.removePeer(p)
	s.handler.OnPeerDisconnected(p)
}

func (s *Server) OnMessage(p *Peer, code byte, payload []byte) {
	s.handler.OnMessage(p, code, payload)
}
