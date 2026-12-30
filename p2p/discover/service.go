package discover

import (
	"bytes"
	"crypto/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	discoverpb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

var log = gtronlog.NewModule("p2p/discover")

const (
	discoverCycle           = 7200 * time.Millisecond // libp2p KademliaOptions.DISCOVER_CYCLE
	pingInterval            = 60 * time.Second        // how often we re-ping table nodes to refresh liveness
	pingTimeout             = 15 * time.Second        // libp2p KadService.pingTimeout
	findNodeTTL             = 30 * time.Second        // window during which Neighbours replies are accepted
	kademliaAlpha           = 3                       // libp2p KademliaOptions.ALPHA
	kademliaMaxLoop         = 5                       // libp2p KademliaOptions.MAX_LOOP_NUM
	kademliaMaxSteps        = 8                       // libp2p KademliaOptions.MAX_STEPS
	kademliaWait            = 100 * time.Millisecond  // libp2p KademliaOptions.WAIT_TIME
	maxUDPPacket            = 4096                    // fits dual-stack 16-entry Neighbours frames
	maxBootstrapSeeds       = 128
	maxPacketWorkers        = 64
	maxPendingPings         = 1024
	maxInboundBondPings     = 256
	maxOutboundPendingPings = maxPendingPings - maxInboundBondPings
	maxPendingReplacements  = 256
	maxBondedNodes          = 4096
	bondedTTL               = time.Hour
	bootstrapConcurrency    = 16

	// Unbonded inbound MsgPing rate limits prevent spoofed-source reflection
	// amplification and inbound-bond budget saturation.
	inboundUnbondedPongGlobalRate = 128.0
	inboundUnbondedPongPerIPRate  = 4.0
	inboundUnbondedPongPerIPBurst = 8.0
	inboundBondGlobalRate         = 64.0
	inboundBondPerIPRate          = 2.0
	inboundBondPerIPBurst         = 4.0
	maxInboundPingIPLimiters      = 4096
	maxInboundPingEvictScan       = 32
	inboundPingIPLimiterTTL       = 5 * time.Minute
)

// Service is the discovery service that maintains the routing table and discovers
// new peers via the TRON UDP discovery protocol.
type Service struct {
	conn        *Conn
	table       *Table
	localID     []byte
	networkID   int32
	epMu        sync.RWMutex
	localEP     *discoverpb.Endpoint
	udpPort     int
	onNewPeer   func(addr string) // called when a new reachable peer is discovered
	quit        chan struct{}
	lifecycleMu sync.Mutex
	stopping    bool
	stopDone    chan struct{}
	started     atomic.Bool
	enableIPv6  atomic.Bool
	wg          sync.WaitGroup
	packetSem   chan struct{}
	seeds       []*net.UDPAddr // bootstrap addresses we keep re-pinging until their pong installs real nodeIDs
	seedSet     map[string]struct{}
	seedsMu     sync.Mutex

	lookupCycle         int
	pingOffset          int // owned exclusively by maintainLoop
	tablePath           string
	pendingPings        map[string]*pendingPing
	pendingReplacements map[string]*Node
	bonded              map[string]time.Time
	pendingPingsMu      sync.Mutex
	pendingFindNodes    map[string]time.Time
	pendingFindMu       sync.Mutex

	inboundLimitMu    sync.Mutex
	inboundPongGlobal pingRateBucket
	inboundBondGlobal pingRateBucket
	inboundPongPerIP  map[string]*pingRateBucket
	inboundBondPerIP  map[string]*pingRateBucket

	// sendPingFn is an optional test override for s.conn.SendPing.
	sendPingFn func(target *net.UDPAddr, localEP, remoteEP *discoverpb.Endpoint, networkID int32) error
}

// pendingPing tracks an outbound ping waiting for a pong response.
type pendingPing struct {
	sentAt      time.Time
	ip          net.IP
	port        int
	expectedID  []byte
	inboundBond bool
	activeSends int  // concurrent SendPing calls sharing this pending entry
	succeeded   bool // true once at least one SendPing completed without local error
}

type pingRateBucket struct {
	tokens   float64
	lastTick time.Time
}

// NewService creates a discovery service.
//
// listenAddr: "host:port" for UDP discovery socket (typically same port as TCP).
// nodeID: 64-byte random node identity (use GenerateNodeID()).
// networkID: network identifier sent in PingMessage.Version (matches java-tron networkId).
// onNewPeer: callback invoked when a new peer is ready to dial (addr = "host:port").
// Pass nil for onNewPeer and set it later via SetOnNewPeer before Start().
func NewService(listenAddr string, nodeID []byte, networkID int32, onNewPeer func(addr string)) (*Service, error) {
	return NewServiceWithIPv6(listenAddr, nodeID, networkID, true, onNewPeer)
}

// NewServiceWithIPv6 creates a discovery service honoring enableIPv6 for the
// bound UDP socket address family (udp4 when disabled).
func NewServiceWithIPv6(listenAddr string, nodeID []byte, networkID int32, enableIPv6 bool, onNewPeer func(addr string)) (*Service, error) {
	return NewServiceWithConfig(Config{ListenAddr: listenAddr, NodeID: nodeID, NetworkID: networkID, EnableIPv6: enableIPv6, OnNewPeer: onNewPeer})
}

// Config separates the TCP port advertised on the wire from the UDP socket.
type Config struct {
	ListenAddr string
	NodeID     []byte
	NetworkID  int32
	EnableIPv6 bool
	OnNewPeer  func(string)
	TCPPort    int // <= 0 uses the bound UDP port
}

// NewServiceWithConfig opens a UDP socket and configures its advertised endpoint.
func NewServiceWithConfig(cfg Config) (*Service, error) {
	if cfg.TCPPort > 65535 {
		return nil, &net.AddrError{Err: "invalid TCP port", Addr: strconv.Itoa(cfg.TCPPort)}
	}
	conn, err := NewConnWithIPv6(cfg.ListenAddr, cfg.EnableIPv6)
	if err != nil {
		return nil, err
	}

	svc := newService(cfg, conn.LocalAddr().(*net.UDPAddr).Port)
	svc.conn = conn
	return svc, nil
}

func newService(cfg Config, udpPort int) *Service {
	host, _, _ := net.SplitHostPort(cfg.ListenAddr)
	port := cfg.TCPPort
	if port <= 0 {
		port = udpPort
	}

	ip := net.ParseIP(host)
	if ip == nil || ip.IsUnspecified() {
		ip = net.ParseIP("127.0.0.1")
	}

	localEP := &discoverpb.Endpoint{
		NodeId: cfg.NodeID,
		Port:   int32(port),
	}
	if ip4 := ip.To4(); ip4 != nil {
		localEP.Address = []byte(ip4.String())
	} else {
		localEP.AddressIpv6 = []byte(ip.String())
	}

	svc := &Service{
		table:               NewTable(cfg.NodeID),
		localID:             cfg.NodeID,
		networkID:           cfg.NetworkID,
		localEP:             localEP,
		udpPort:             udpPort,
		onNewPeer:           cfg.OnNewPeer,
		quit:                make(chan struct{}),
		stopDone:            make(chan struct{}),
		packetSem:           make(chan struct{}, maxPacketWorkers),
		seedSet:             make(map[string]struct{}),
		pendingPings:        make(map[string]*pendingPing),
		pendingReplacements: make(map[string]*Node),
		bonded:              make(map[string]time.Time),
		pendingFindNodes:    make(map[string]time.Time),
		inboundPongPerIP:    make(map[string]*pingRateBucket),
		inboundBondPerIP:    make(map[string]*pingRateBucket),
	}
	svc.enableIPv6.Store(cfg.EnableIPv6)
	return svc
}

// SetTCPPort lets the TCP server supply its actual listen port after binding.
func (s *Service) SetTCPPort(port int) {
	if port <= 0 || port > 65535 {
		return
	}
	s.epMu.Lock()
	s.localEP.Port = int32(port)
	s.epMu.Unlock()
}

// SetEnableIPv6 toggles whether IPv6-only neighbours and peers are dialed when
// no IPv4 endpoint is available.
func (s *Service) SetEnableIPv6(enabled bool) {
	if s == nil {
		return
	}
	s.enableIPv6.Store(enabled)
}

func (s *Service) hasLocalIPv4() bool {
	if s == nil {
		return false
	}
	s.epMu.RLock()
	hasV4 := s.localEP != nil && len(s.localEP.Address) > 0
	s.epMu.RUnlock()
	return hasV4
}

func (s *Service) preferTargetIP(n *Node, enableIPv6 bool) net.IP {
	if n == nil {
		return nil
	}
	if s.hasLocalIPv4() {
		return n.PreferIP(enableIPv6)
	}
	if !enableIPv6 {
		return nil
	}
	if n.IPv6 != nil && !n.IPv6.IsUnspecified() {
		return n.IPv6
	}
	if n.IP != nil && !n.IP.IsUnspecified() && n.IP.To4() == nil {
		return n.IP
	}
	return nil
}

func (s *Service) localEndpoint() *discoverpb.Endpoint {
	s.epMu.RLock()
	ep := proto.Clone(s.localEP).(*discoverpb.Endpoint)
	s.epMu.RUnlock()
	return ep
}

// SetTablePath configures an optional JSON file path used by Start/Stop to
// restore and persist the Kademlia routing table across restarts.
func (s *Service) SetTablePath(path string) {
	s.tablePath = path
}

// SetOnNewPeer sets the callback invoked when a newly discovered peer is available to dial.
// Must be called before Start().
func (s *Service) SetOnNewPeer(fn func(addr string)) {
	s.onNewPeer = fn
}

// LocalAddr returns the local UDP address bound by the discovery service.
func (s *Service) LocalAddr() net.Addr {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.LocalAddr()
}

// SetExternalIP overrides the address advertised in outbound discovery
// endpoints. The UDP source address remains authoritative for peers that
// choose to canonicalize it, but java-tron also propagates this endpoint in
// neighbour replies.
func (s *Service) SetExternalIP(ip string) {
	ip = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(ip), "["), "]")
	parsed := net.ParseIP(ip)
	if parsed == nil {
		return
	}
	s.epMu.Lock()
	defer s.epMu.Unlock()
	if ip4 := parsed.To4(); ip4 != nil {
		s.localEP.Address = []byte(ip4.String())
		return
	}
	s.localEP.Address = nil
	s.localEP.AddressIpv6 = []byte(parsed.String())
}

// SetExternalIPv6 overrides the IPv6 address advertised alongside IPv4 in
// outbound discovery endpoints.
func (s *Service) SetExternalIPv6(ip string) {
	ip = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(ip), "["), "]")
	parsed := net.ParseIP(ip)
	if parsed == nil || parsed.To4() != nil {
		return
	}
	s.epMu.Lock()
	s.localEP.AddressIpv6 = []byte(parsed.String())
	s.epMu.Unlock()
}

// AddBootstrap records seed node addresses and sends them initial pings.
// Seeds are deduplicated and capped at maxBootstrapSeeds; each seed is removed
// once a solicited Pong installs it into the routing table.
func (s *Service) AddBootstrap(addrs []string) {
	if s == nil || len(addrs) == 0 {
		return
	}
	s.lifecycleMu.Lock()
	if s.stopping {
		s.lifecycleMu.Unlock()
		return
	}
	s.lifecycleMu.Unlock()

	var toPing []*net.UDPAddr
	enableIPv6 := s.enableIPv6.Load()
	hasV4 := s.hasLocalIPv4()
	udpNet := "udp"
	if !enableIPv6 {
		udpNet = "udp4"
	} else if !hasV4 {
		udpNet = "udp6"
	}
	for _, addr := range addrs {
		if !enableIPv6 && isIPv6HostPort(addr) {
			continue
		}
		udpAddr, err := net.ResolveUDPAddr(udpNet, addr)
		if err != nil || udpAddr.IP == nil || udpAddr.Port <= 0 || udpAddr.Port > 65535 {
			continue
		}
		if !hasV4 && udpAddr.IP.To4() != nil {
			continue
		}
		key := addrKey(udpAddr.IP, udpAddr.Port)
		if key == "" {
			continue
		}
		s.seedsMu.Lock()
		if s.seedSet == nil {
			s.seedSet = make(map[string]struct{})
		}
		if _, exists := s.seedSet[key]; exists || len(s.seeds) >= maxBootstrapSeeds {
			s.seedsMu.Unlock()
			continue
		}
		s.seedSet[key] = struct{}{}
		s.seeds = append(s.seeds, udpAddr)
		s.seedsMu.Unlock()
		toPing = append(toPing, udpAddr)
	}
	if len(toPing) == 0 {
		return
	}

	sem := make(chan struct{}, bootstrapConcurrency)
	for _, ua := range toPing {
		remoteEP := endpointFromUDPAddr(ua)
		s.lifecycleMu.Lock()
		if s.stopping {
			s.lifecycleMu.Unlock()
			return
		}
		s.wg.Add(1)
		s.lifecycleMu.Unlock()
		go func(target *net.UDPAddr, ep *discoverpb.Endpoint) {
			defer s.wg.Done()
			select {
			case sem <- struct{}{}:
			case <-s.quit:
				return
			}
			defer func() { <-sem }()
			if err := s.sendPingAndTrack(target, ep); err != nil {
				log.Debug("Seed ping failed", "addr", target.String(), "err", err)
			}
		}(ua, remoteEP)
	}
}

func endpointFromUDPAddr(ua *net.UDPAddr) *discoverpb.Endpoint {
	ep := &discoverpb.Endpoint{
		Port: int32(ua.Port),
	}
	if ip4 := ua.IP.To4(); ip4 != nil {
		ep.Address = []byte(ip4.String())
	} else {
		ep.AddressIpv6 = []byte(ua.IP.String())
	}
	return ep
}

func (s *Service) removeSeed(ip net.IP, port int) {
	key := addrKey(ip, port)
	if key == "" {
		return
	}
	s.seedsMu.Lock()
	defer s.seedsMu.Unlock()
	if _, exists := s.seedSet[key]; !exists {
		return
	}
	delete(s.seedSet, key)
	filtered := s.seeds[:0]
	for _, ua := range s.seeds {
		if addrKey(ua.IP, ua.Port) == key {
			continue
		}
		filtered = append(filtered, ua)
	}
	s.seeds = filtered
}

// Start begins the discovery service background goroutines.
func (s *Service) Start() {
	if s == nil {
		return
	}
	s.lifecycleMu.Lock()
	if s.stopping || s.started.Load() {
		s.lifecycleMu.Unlock()
		return
	}
	s.started.Store(true)
	loaded := 0
	if s.tablePath != "" {
		var err error
		loaded, err = s.table.load(s.tablePath, true)
		if err != nil {
			log.Warn("Failed to load discovery routing table", "path", s.tablePath, "err", err)
		} else if loaded > 0 {
			log.Info("Loaded discovery routing table", "path", s.tablePath, "nodes", loaded)
		}
	}
	s.wg.Add(2)
	go s.readLoop()
	go s.maintainLoop(loaded > 0)
	s.lifecycleMu.Unlock()
}

// Stop shuts down the service and waits for goroutines to finish. Safe to call multiple times.
func (s *Service) Stop() {
	if s == nil {
		return
	}
	s.lifecycleMu.Lock()
	if s.stopDone == nil {
		s.stopDone = make(chan struct{})
	}
	stopDone := s.stopDone
	first := !s.stopping
	s.stopping = true
	if first && s.quit != nil {
		close(s.quit)
	}
	s.lifecycleMu.Unlock()
	if !first {
		<-stopDone
		return
	}
	if s.conn != nil {
		s.conn.Close()
	}
	s.wg.Wait()
	if s.tablePath != "" && s.started.Load() {
		if err := s.table.Save(s.tablePath); err != nil {
			log.Warn("Failed to persist discovery routing table", "path", s.tablePath, "err", err)
		}
	}
	close(stopDone)
}

// readLoop reads incoming UDP datagrams and handles them.
func (s *Service) readLoop() {
	defer s.wg.Done()
	if s.packetSem == nil {
		s.packetSem = make(chan struct{}, maxPacketWorkers)
	}
	buf := make([]byte, maxUDPPacket)
	for {
		n, from, err := s.conn.ReadFrom(buf)
		if err != nil {
			select {
			case <-s.quit:
				return
			default:
				log.Debug("Discover read error", "err", err)
				continue
			}
		}
		if n < 2 || n >= MaxDiscoveryPacketSize {
			continue
		}
		select {
		case s.packetSem <- struct{}{}:
		case <-s.quit:
			return
		default:
			continue
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		s.lifecycleMu.Lock()
		if s.stopping {
			s.lifecycleMu.Unlock()
			<-s.packetSem
			return
		}
		s.wg.Add(1)
		s.lifecycleMu.Unlock()
		go func(payload []byte, addr *net.UDPAddr) {
			defer s.wg.Done()
			defer func() { <-s.packetSem }()
			s.handlePacket(payload, addr)
		}(pkt, from)
	}
}

// applySenderAddr retains only the family observed on the socket. A claimed
// address in the other family has no bond and must never become a probe,
// gossip or persistence target. Local dual-stack endpoints are unaffected.
func applySenderAddr(sender *Node, from *net.UDPAddr) {
	sender.IP = from.IP
	sender.IPv6 = nil
	if from.IP.To4() == nil {
		sender.IPv6 = from.IP
	}
	sender.Port = from.Port
}

func (s *Service) isBonded(ip net.IP, port int) bool {
	key := addrKey(ip, port)
	if key == "" {
		return false
	}
	now := time.Now()
	s.pendingPingsMu.Lock()
	defer s.pendingPingsMu.Unlock()
	if exp, ok := s.bonded[key]; ok {
		if now.Before(exp) {
			return true
		}
		delete(s.bonded, key)
	}
	return false
}

func (s *Service) markBonded(ip net.IP, port int) {
	key := addrKey(ip, port)
	if key == "" {
		return
	}
	now := time.Now()
	s.pendingPingsMu.Lock()
	if s.bonded == nil {
		s.bonded = make(map[string]time.Time)
	}
	if len(s.bonded) >= maxBondedNodes {
		for k, exp := range s.bonded {
			if !now.Before(exp) {
				delete(s.bonded, k)
			}
		}
		if len(s.bonded) >= maxBondedNodes {
			var oldestKey string
			var oldestExp time.Time
			for k, exp := range s.bonded {
				if oldestKey == "" || exp.Before(oldestExp) {
					oldestKey = k
					oldestExp = exp
				}
			}
			if oldestKey != "" {
				delete(s.bonded, oldestKey)
			}
		}
	}
	s.bonded[key] = now.Add(bondedTTL)
	s.pendingPingsMu.Unlock()
}

// handlePacket processes a single incoming UDP datagram.
func (s *Service) handlePacket(data []byte, from *net.UDPAddr) {
	if from == nil || from.IP == nil {
		return
	}
	msgType, payload, err := DecodeMessage(data)
	if err != nil {
		return
	}

	unmarshalOpts := proto.UnmarshalOptions{DiscardUnknown: true}

	switch msgType {
	case MsgPing:
		var ping discoverpb.PingMessage
		if err := unmarshalOpts.Unmarshal(payload, &ping); err != nil {
			return
		}
		if ping.Version != s.networkID {
			return
		}
		if !ValidEndpoint(ping.From) {
			return
		}
		if ping.To != nil && !ValidAddressFields(ping.To.Address, ping.To.AddressIpv6) {
			return
		}
		sender := EndpointToNode(ping.From)
		if sender == nil {
			return
		}
		applySenderAddr(sender, from)
		if !ValidNode(sender) || bytes.Equal(sender.ID, s.localID) {
			return
		}

		if !s.isBonded(from.IP, from.Port) {
			if !s.allowUnbondedInboundPong(from.IP) {
				return
			}
			// Reply with pong echoing our own networkID (java-tron Pong.Echo = networkId).
			if s.conn != nil {
				if err := s.conn.SendPong(from, s.localEndpoint(), s.networkID); err != nil {
					log.Debug("Pong send failed", "addr", from.String(), "err", err)
				}
			}
			// Verify source address reachability with a reverse Ping->Pong bond
			// under dedicated inbound-bond rate and capacity budgets so spoofed
			// inbound Pings cannot starve outbound discovery or amplify reflection.
			if s.allowInboundBondPing(from.IP) {
				_, _ = s.sendPingAndTrackOpts(from, endpointFromUDPAddr(from), true, nil)
			}
			return
		}

		// Bonded peer: reply with pong and refresh bucket.
		if s.conn != nil {
			if err := s.conn.SendPong(from, s.localEndpoint(), s.networkID); err != nil {
				log.Debug("Pong send failed", "addr", from.String(), "err", err)
			}
		}
		s.addOrProbeBucket(sender)

	case MsgPong:
		var pong discoverpb.PongMessage
		if err := unmarshalOpts.Unmarshal(payload, &pong); err != nil {
			return
		}
		if pong.Echo != s.networkID {
			return
		}
		if !ValidEndpoint(pong.From) {
			return
		}
		sender := EndpointToNode(pong.From)
		if sender == nil {
			return
		}
		applySenderAddr(sender, from)
		if !ValidNode(sender) || bytes.Equal(sender.ID, s.localID) {
			return
		}

		// Require a matching pending outbound ping (and matching expected NodeID
		// when pinging a known node identity) to block spoofed Pong poisoning.
		key := addrKey(from.IP, from.Port)
		s.pendingPingsMu.Lock()
		pp, solicited := s.pendingPings[key]
		var sentAt time.Time
		if solicited {
			if len(pp.expectedID) == NodeIDLen && !bytes.Equal(sender.ID, pp.expectedID) {
				s.pendingPingsMu.Unlock()
				return
			}
			sentAt = pp.sentAt
			delete(s.pendingPings, key)
			delete(s.pendingReplacements, key)
		}
		s.pendingPingsMu.Unlock()
		if !solicited {
			return
		}
		if rtt := time.Since(sentAt); rtt >= 0 {
			sender.RTT = rtt
		}

		s.markBonded(from.IP, from.Port)
		s.removeSeed(from.IP, from.Port)
		if !s.addOrProbeBucket(sender) || s.onNewPeer == nil {
			return
		}
		// The table always tracks UDP. Java requires matching ports. Also
		// support peers sharing our explicitly configured split-port pair.
		tcp := int(pong.From.Port)
		if tcp == from.Port || (from.Port == s.udpPort && tcp == int(s.localEndpoint().Port)) {
			s.onNewPeer(addrKey(from.IP, tcp))
		}

	case MsgFindNode:
		var fn discoverpb.FindNeighbours
		if err := unmarshalOpts.Unmarshal(payload, &fn); err != nil {
			return
		}
		if !ValidEndpoint(fn.From) || len(fn.TargetId) != NodeIDLen {
			return
		}
		fromNode := EndpointToNode(fn.From)
		if fromNode == nil || !ValidNode(fromNode) {
			return
		}
		// Require a prior bidirectional Ping/Pong bond before reflecting Neighbours
		// replies so spoofed UDP packets cannot use us as a reflection amplifier,
		// and enforce per-source UDP rate limits even on bonded peers.
		if !s.isBonded(from.IP, from.Port) || !s.allowInboundLimit(from.IP, false) {
			return
		}
		closest := s.table.Closest(fn.TargetId, BucketSize)
		eps := make([]*discoverpb.Endpoint, 0, len(closest))
		for _, n := range closest {
			if ValidNode(n) {
				eps = append(eps, n.Endpoint())
			}
		}
		if s.conn != nil {
			s.conn.SendNeighboursWithTimestamp(from, s.localEndpoint(), eps, fn.Timestamp) //nolint:errcheck
		}

	case MsgNeighbours:
		var nb discoverpb.Neighbours
		if err := unmarshalOpts.Unmarshal(payload, &nb); err != nil {
			return
		}
		if !ValidEndpoint(nb.From) || len(nb.Neighbours) > BucketSize {
			return
		}
		if !s.consumePendingFindNode(from.IP, from.Port) {
			return
		}
		enableIPv6 := s.enableIPv6.Load()
		for _, ep := range nb.Neighbours {
			if !ValidEndpoint(ep) {
				continue
			}
			n := EndpointToNode(ep)
			if !ValidNode(n) || bytes.Equal(n.ID, s.localID) {
				continue
			}
			targetIP := s.preferTargetIP(n, enableIPv6)
			if targetIP == nil || targetIP.IsUnspecified() {
				continue
			}
			if !enableIPv6 && targetIP.To4() == nil {
				continue
			}
			// Ping each valid neighbour first; add to table only after a solicited Pong confirms liveness.
			udpAddr := &net.UDPAddr{IP: targetIP, Port: n.Port}
			_ = s.sendPingAndTrack(udpAddr, n.Endpoint())
		}
	}
}

// maintainLoop periodically pings known nodes, performs target-rotating lookups,
// and evicts timed-out pending pings.
func (s *Service) maintainLoop(initialPing bool) {
	defer s.wg.Done()
	if initialPing {
		s.pingAll()
	}
	pingTicker := time.NewTicker(pingInterval)
	discoverTicker := time.NewTicker(discoverCycle)
	cleanupTicker := time.NewTicker(5 * time.Second)
	defer pingTicker.Stop()
	defer discoverTicker.Stop()
	defer cleanupTicker.Stop()

	for {
		select {
		case <-s.quit:
			return
		case <-pingTicker.C:
			s.pingAll()
		case <-discoverTicker.C:
			s.lookup(s.nextLookupTarget())
		case <-cleanupTicker.C:
			s.evictTimedOutPings()
		}
	}
}

// pingAll sends pings to a rotating window of known table nodes across all
// buckets to refresh liveness, and re-pings unbonded bootstrap seeds.
// Called exclusively by maintainLoop so pingOffset needs no synchronization.
func (s *Service) pingAll() {
	const maxPingBatch = 256
	enableIPv6 := s.enableIPv6.Load()
	entries := s.table.Entries()
	if len(entries) > 0 {
		count := len(entries)
		if count > maxPingBatch {
			count = maxPingBatch
		}
		start := s.pingOffset % len(entries)
		s.pingOffset = (start + count) % len(entries)
		for i := 0; i < count; i++ {
			select {
			case <-s.quit:
				return
			default:
			}
			n := entries[(start+i)%len(entries)]
			targetIP := s.preferTargetIP(n, enableIPv6)
			if targetIP == nil || targetIP.IsUnspecified() {
				continue
			}
			udpAddr := &net.UDPAddr{IP: targetIP, Port: n.Port}
			_ = s.sendPingAndTrack(udpAddr, n.Endpoint())
		}
	}

	s.seedsMu.Lock()
	seeds := append([]*net.UDPAddr(nil), s.seeds...)
	s.seedsMu.Unlock()
	for _, ua := range seeds {
		select {
		case <-s.quit:
			return
		default:
		}
		_ = s.sendPingAndTrack(ua, endpointFromUDPAddr(ua))
	}
}

// nextLookupTarget returns the lookup target for the current cycle.
// Every kademliaMaxLoop-th cycle the local node ID is used (table self-health);
// all other cycles use a random 64-byte target.
func (s *Service) nextLookupTarget() []byte {
	s.lookupCycle++
	if s.lookupCycle%kademliaMaxLoop == 0 {
		return s.table.localID
	}
	return randomBytes(NodeIDLen)
}

// lookup re-reads the closest bucket-sized shortlist after every wave so
// neighbours that finish bonding during the wait can join the next wave.
func (s *Service) lookup(target []byte) {
	if s.conn == nil {
		return
	}
	s.lookupRounds(target, s.conn.SendFindNode)
}

func (s *Service) lookupRounds(target []byte, send func(*net.UDPAddr, *discoverpb.Endpoint, []byte) error) {
	tried := make(map[string]bool)
	for round := 0; round < kademliaMaxSteps; round++ {
		sent := 0
		for _, n := range s.table.Closest(target, BucketSize) {
			if tried[string(n.ID)] {
				continue
			}
			ip := s.preferTargetIP(n, s.enableIPv6.Load())
			if ip == nil || ip.IsUnspecified() {
				continue
			}
			select {
			case <-s.quit:
				return
			default:
			}
			tried[string(n.ID)] = true
			s.recordPendingFindNode(ip, n.Port)
			if err := send(&net.UDPAddr{IP: ip, Port: n.Port}, s.localEndpoint(), target); err != nil {
				s.consumePendingFindNode(ip, n.Port)
			}
			sent++
			if sent == kademliaAlpha {
				break
			}
		}
		if sent == 0 || round+1 == kademliaMaxSteps {
			return
		}
		select {
		case <-s.quit:
			return
		case <-time.After(kademliaWait):
		}
	}
}

func addrKey(ip net.IP, port int) string {
	if ip == nil {
		return ""
	}
	return net.JoinHostPort(ip.String(), strconv.Itoa(port))
}

func (s *Service) recordPendingFindNode(ip net.IP, port int) {
	key := addrKey(ip, port)
	if key == "" {
		return
	}
	s.pendingFindMu.Lock()
	if s.pendingFindNodes == nil {
		s.pendingFindNodes = make(map[string]time.Time)
	}
	s.pendingFindNodes[key] = time.Now().Add(findNodeTTL)
	s.pendingFindMu.Unlock()
}

func (s *Service) consumePendingFindNode(ip net.IP, port int) bool {
	key := addrKey(ip, port)
	if key == "" {
		return false
	}
	now := time.Now()
	s.pendingFindMu.Lock()
	defer s.pendingFindMu.Unlock()
	exp, ok := s.pendingFindNodes[key]
	if ok {
		delete(s.pendingFindNodes, key)
	}
	return ok && !now.After(exp)
}

func refillPingBucket(b *pingRateBucket, now time.Time, rate, burst float64) {
	if b.lastTick.IsZero() {
		b.tokens = burst
		b.lastTick = now
		return
	}
	if now.Before(b.lastTick) {
		// Never move lastTick backwards on out-of-order timestamps.
		return
	}
	if dt := now.Sub(b.lastTick).Seconds(); dt > 0 {
		b.tokens += dt * rate
		if b.tokens > burst {
			b.tokens = burst
		}
	}
	b.lastTick = now
}

// evictPingIPLimiterSampleLocked bounds per-admission eviction work to
// maxInboundPingEvictScan entries so random-IP floods cannot trigger O(N) map scans.
func evictPingIPLimiterSampleLocked(m map[string]*pingRateBucket, now time.Time) {
	cutoff := now.Add(-inboundPingIPLimiterTTL)
	scanned := 0
	evicted := false
	var oldestKey string
	var oldestTick time.Time
	for k, b := range m {
		scanned++
		if b.lastTick.Before(cutoff) {
			delete(m, k)
			evicted = true
		} else if oldestKey == "" || b.lastTick.Before(oldestTick) {
			oldestKey = k
			oldestTick = b.lastTick
		}
		if scanned >= maxInboundPingEvictScan {
			break
		}
	}
	if !evicted && len(m) >= maxInboundPingIPLimiters && oldestKey != "" {
		delete(m, oldestKey)
	}
}

func pruneExpiredPingIPLimitersLocked(m map[string]*pingRateBucket, now time.Time) {
	cutoff := now.Add(-inboundPingIPLimiterTTL)
	for k, b := range m {
		if b.lastTick.Before(cutoff) {
			delete(m, k)
		}
	}
}

func (s *Service) allowUnbondedInboundPong(ip net.IP) bool {
	return s.allowInboundLimit(ip, true)
}

func (s *Service) allowInboundBondPing(ip net.IP) bool {
	return s.allowInboundLimit(ip, false)
}

func (s *Service) allowInboundLimit(ip net.IP, isPong bool) bool {
	if ip == nil {
		return false
	}
	s.inboundLimitMu.Lock()
	defer s.inboundLimitMu.Unlock()
	return s.allowInboundLimitLocked(ip, time.Now(), isPong)
}

func (s *Service) allowInboundLimitAt(ip net.IP, now time.Time, isPong bool) bool {
	if ip == nil {
		return false
	}
	s.inboundLimitMu.Lock()
	defer s.inboundLimitMu.Unlock()
	return s.allowInboundLimitLocked(ip, now, isPong)
}

func pingLimiterScopeKey(ip net.IP) string {
	if ip4 := ip.To4(); ip4 != nil {
		return ip4.String()
	}
	if len(ip) == net.IPv6len && !ip.IsLoopback() {
		return ip.Mask(net.CIDRMask(64, 128)).String()
	}
	return ip.String()
}

func (s *Service) allowInboundLimitLocked(ip net.IP, now time.Time, isPong bool) bool {
	var global *pingRateBucket
	var perIP map[string]*pingRateBucket
	var gRate, gBurst, ipRate, ipBurst float64
	if isPong {
		global = &s.inboundPongGlobal
		if s.inboundPongPerIP == nil {
			s.inboundPongPerIP = make(map[string]*pingRateBucket)
		}
		perIP = s.inboundPongPerIP
		gRate, gBurst = inboundUnbondedPongGlobalRate, inboundUnbondedPongGlobalRate
		ipRate, ipBurst = inboundUnbondedPongPerIPRate, inboundUnbondedPongPerIPBurst
	} else {
		global = &s.inboundBondGlobal
		if s.inboundBondPerIP == nil {
			s.inboundBondPerIP = make(map[string]*pingRateBucket)
		}
		perIP = s.inboundBondPerIP
		gRate, gBurst = inboundBondGlobalRate, inboundBondGlobalRate
		ipRate, ipBurst = inboundBondPerIPRate, inboundBondPerIPBurst
	}

	// Check global budget FIRST before touching or pruning perIP so random-IP
	// floods under global saturation are rejected in O(1) with zero map churn.
	refillPingBucket(global, now, gRate, gBurst)
	if global.tokens < 1.0 {
		return false
	}

	ipKey := pingLimiterScopeKey(ip)
	ipB := perIP[ipKey]
	if ipB == nil {
		if len(perIP) >= maxInboundPingIPLimiters {
			evictPingIPLimiterSampleLocked(perIP, now)
		}
		ipB = &pingRateBucket{tokens: ipBurst, lastTick: now}
		perIP[ipKey] = ipB
	} else {
		refillPingBucket(ipB, now, ipRate, ipBurst)
	}
	if ipB.tokens < 1.0 {
		return false
	}
	ipB.tokens -= 1.0
	global.tokens -= 1.0
	return true
}

func (s *Service) pendingPingCountsLocked() (inbound, outbound int) {
	for _, pp := range s.pendingPings {
		if pp != nil && pp.inboundBond {
			inbound++
		} else {
			outbound++
		}
	}
	return inbound, outbound
}

// sendPingAndTrack sends a Ping to target and records it in pendingPings for
// liveness tracking. Stale entries are evicted by evictTimedOutPings.
func (s *Service) sendPingAndTrack(target *net.UDPAddr, remoteEP *discoverpb.Endpoint) error {
	_, err := s.sendPingAndTrackOpts(target, remoteEP, false, nil)
	return err
}

// sendPingAndTrackOpts atomically admits pendingPings (and an optional bucket
// replacement entry) under partitioned inbound-bond vs outbound budgets, sends
// the UDP Ping, and rolls back newly inserted entries if the local send fails
// without clobbering concurrent overlapping sends or replacement probes.
func (s *Service) sendPingAndTrackOpts(target *net.UDPAddr, remoteEP *discoverpb.Endpoint, inboundBond bool, replacement *Node) (bool, error) {
	if (s.conn == nil && s.sendPingFn == nil) || target == nil || target.IP == nil {
		return false, nil
	}
	key := addrKey(target.IP, target.Port)
	if key == "" {
		return false, nil
	}
	now := time.Now()
	var entry *pendingPing
	var insertedRepl bool

	s.pendingPingsMu.Lock()
	if s.pendingPings == nil {
		s.pendingPings = make(map[string]*pendingPing)
	}
	existingPing, pingExists := s.pendingPings[key]
	if !pingExists {
		if len(s.pendingPings) >= maxPendingPings {
			s.pendingPingsMu.Unlock()
			return false, nil
		}
		if len(s.pendingPings) >= maxInboundBondPings {
			inboundCnt, outboundCnt := s.pendingPingCountsLocked()
			if inboundBond && inboundCnt >= maxInboundBondPings {
				s.pendingPingsMu.Unlock()
				return false, nil
			}
			if !inboundBond && outboundCnt >= maxOutboundPendingPings {
				s.pendingPingsMu.Unlock()
				return false, nil
			}
		}
	}
	if replacement != nil {
		if s.pendingReplacements == nil {
			s.pendingReplacements = make(map[string]*Node)
		}
		if _, replExists := s.pendingReplacements[key]; replExists || len(s.pendingReplacements) >= maxPendingReplacements {
			s.pendingPingsMu.Unlock()
			return false, nil
		}
		s.pendingReplacements[key] = replacement
		insertedRepl = true
	}
	var expectedID []byte
	if remoteEP != nil && len(remoteEP.NodeId) == NodeIDLen {
		expectedID = append([]byte(nil), remoteEP.NodeId...)
	}
	if !pingExists {
		// Preserve the original sentAt for an already-pending ping so repeated
		// pings cannot defer dead-node eviction or block bucket replacement.
		entry = &pendingPing{
			sentAt:      now,
			ip:          target.IP,
			port:        target.Port,
			expectedID:  expectedID,
			inboundBond: inboundBond,
			activeSends: 1,
		}
		s.pendingPings[key] = entry
	} else {
		entry = existingPing
		if entry.activeSends == 0 {
			// A pre-existing idle entry is already live (sent earlier or installed
			// directly by a caller) and must not be rolled back by a failed re-ping.
			entry.succeeded = true
		}
		entry.activeSends++
	}
	s.pendingPingsMu.Unlock()

	var err error
	if s.sendPingFn != nil {
		err = s.sendPingFn(target, s.localEndpoint(), remoteEP, s.networkID)
	} else {
		err = s.conn.SendPing(target, s.localEndpoint(), remoteEP, s.networkID)
	}

	s.pendingPingsMu.Lock()
	entry.activeSends--
	if err == nil {
		if s.pendingPings[key] == entry && !entry.succeeded {
			entry.succeeded = true
			entry.sentAt = time.Now()
		}
	} else {
		if insertedRepl && s.pendingReplacements[key] == replacement {
			delete(s.pendingReplacements, key)
		}
		// Only remove pendingPings[key] if this entry was never successfully sent,
		// no overlapping send is still in flight, and no replacement depends on it.
		if s.pendingPings[key] == entry && !entry.succeeded && entry.activeSends == 0 && s.pendingReplacements[key] == nil {
			delete(s.pendingPings, key)
		}
	}
	s.pendingPingsMu.Unlock()
	if err != nil {
		return false, err
	}
	return true, nil
}

// addOrProbeBucket inserts candidate if its bucket has space; if the bucket is
// full, it atomically records candidate as a replacement alongside a liveness
// probe to the oldest entry so live incumbents are kept and dead ones are
// swapped out on pingTimeout. Only an admitted entry returns true.
func (s *Service) addOrProbeBucket(candidate *Node) bool {
	oldest, added := s.table.AddOrCheck(candidate)
	if added || oldest == nil {
		return added
	}
	targetIP := s.preferTargetIP(oldest, s.enableIPv6.Load())
	if targetIP == nil || targetIP.IsUnspecified() {
		return false
	}
	udpAddr := &net.UDPAddr{IP: targetIP, Port: oldest.Port}
	_, _ = s.sendPingAndTrackOpts(udpAddr, oldest.Endpoint(), false, candidate)
	return false
}

// evictTimedOutPings removes pendingPings entries that have not received a pong
// within pingTimeout, removes those dead nodes from the routing table, and
// promotes any queued Kademlia bucket replacement.
func (s *Service) evictTimedOutPings() {
	now := time.Now()
	cutoff := now.Add(-pingTimeout)
	type expiredPing struct {
		ping *pendingPing
		repl *Node
	}
	s.pendingPingsMu.Lock()
	var expired []expiredPing
	for k, p := range s.pendingPings {
		// Never time out or promote replacement for an unconfirmed in-flight send;
		// wait for SendPing to either confirm (starting the timeout window) or roll back.
		if !p.succeeded && p.activeSends > 0 {
			continue
		}
		if p.sentAt.Before(cutoff) {
			repl := s.pendingReplacements[k]
			delete(s.pendingReplacements, k)
			expired = append(expired, expiredPing{ping: p, repl: repl})
			delete(s.pendingPings, k)
		}
	}
	for k, exp := range s.bonded {
		if !now.Before(exp) {
			delete(s.bonded, k)
		}
	}
	s.pendingPingsMu.Unlock()

	s.pendingFindMu.Lock()
	for k, exp := range s.pendingFindNodes {
		if now.After(exp) {
			delete(s.pendingFindNodes, k)
		}
	}
	s.pendingFindMu.Unlock()

	s.inboundLimitMu.Lock()
	if len(s.inboundPongPerIP) > 0 {
		pruneExpiredPingIPLimitersLocked(s.inboundPongPerIP, now)
	}
	if len(s.inboundBondPerIP) > 0 {
		pruneExpiredPingIPLimitersLocked(s.inboundBondPerIP, now)
	}
	s.inboundLimitMu.Unlock()

	for _, item := range expired {
		p := item.ping
		if n := s.table.RemoveByAddr(p.ip, p.port); n > 0 {
			log.Debug("Evicted dead node",
				"ip", p.ip.String(), "port", p.port, "timeout", pingTimeout)
			if item.repl != nil {
				s.table.Add(item.repl)
			}
		}
	}
}

// randomBytes returns n cryptographically random bytes.
func randomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}
