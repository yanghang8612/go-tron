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
	discoverCycle        = 7200 * time.Millisecond // libp2p KademliaOptions.DISCOVER_CYCLE
	pingInterval         = 60 * time.Second        // how often we re-ping table nodes to refresh liveness
	pingTimeout          = 15 * time.Second        // libp2p KadService.pingTimeout
	findNodeTTL          = 30 * time.Second        // window during which Neighbours replies are accepted
	kademliaAlpha        = 3                       // libp2p KademliaOptions.ALPHA
	kademliaMaxLoop      = 5                       // libp2p KademliaOptions.MAX_LOOP_NUM
	kademliaWait         = 100 * time.Millisecond  // libp2p KademliaOptions.WAIT_TIME
	maxUDPPacket         = 4096                    // fits dual-stack 16-entry Neighbours frames
	maxBootstrapSeeds    = 128
	maxPacketWorkers     = 64
	maxPendingPings      = 1024
	maxBondedNodes       = 4096
	bondedTTL            = time.Hour
	bootstrapConcurrency = 16
)

// Service is the discovery service that maintains the routing table and discovers
// new peers via the TRON UDP discovery protocol.
type Service struct {
	conn       *Conn
	table      *Table
	localID    []byte
	networkID  int32
	epMu       sync.RWMutex
	localEP    *discoverpb.Endpoint
	onNewPeer  func(addr string) // called when a new reachable peer is discovered
	quit       chan struct{}
	stopOnce   sync.Once
	started    atomic.Bool
	enableIPv6 atomic.Bool
	wg         sync.WaitGroup
	packetSem  chan struct{}
	seeds      []*net.UDPAddr // bootstrap addresses we keep re-pinging until their pong installs real nodeIDs
	seedSet    map[string]struct{}
	seedsMu    sync.Mutex

	lookupCycle         int
	pingOffset          int
	tablePath           string
	pendingPings        map[string]*pendingPing
	pendingReplacements map[string]*Node
	bonded              map[string]time.Time
	pendingPingsMu      sync.Mutex
	pendingFindNodes    map[string]time.Time
	pendingFindMu       sync.Mutex
}

// pendingPing tracks an outbound ping waiting for a pong response.
type pendingPing struct {
	sentAt time.Time
	ip     net.IP
	port   int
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
	conn, err := NewConnWithIPv6(listenAddr, enableIPv6)
	if err != nil {
		return nil, err
	}

	host, portStr, _ := net.SplitHostPort(listenAddr)
	port, _ := strconv.Atoi(portStr)
	if port <= 0 {
		if ua, ok := conn.LocalAddr().(*net.UDPAddr); ok && ua.Port > 0 {
			port = ua.Port
		}
	}

	ip := net.ParseIP(host)
	if ip == nil || ip.IsUnspecified() {
		ip = net.ParseIP("127.0.0.1")
	}

	localEP := &discoverpb.Endpoint{
		NodeId: nodeID,
		Port:   int32(port),
	}
	if ip4 := ip.To4(); ip4 != nil {
		localEP.Address = []byte(ip4.String())
	} else {
		localEP.AddressIpv6 = []byte(ip.String())
	}

	svc := &Service{
		conn:                conn,
		table:               NewTable(nodeID),
		localID:             nodeID,
		networkID:           networkID,
		localEP:             localEP,
		onNewPeer:           onNewPeer,
		quit:                make(chan struct{}),
		packetSem:           make(chan struct{}, maxPacketWorkers),
		seedSet:             make(map[string]struct{}),
		pendingPings:        make(map[string]*pendingPing),
		pendingReplacements: make(map[string]*Node),
		bonded:              make(map[string]time.Time),
		pendingFindNodes:    make(map[string]time.Time),
	}
	svc.enableIPv6.Store(enableIPv6)
	return svc, nil
}

// SetEnableIPv6 toggles whether dual-stack neighbours and peers prefer IPv6 addresses.
func (s *Service) SetEnableIPv6(enabled bool) {
	if s == nil {
		return
	}
	s.enableIPv6.Store(enabled)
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
	select {
	case <-s.quit:
		return
	default:
	}

	var toPing []*net.UDPAddr
	udpNet := "udp"
	if !s.enableIPv6.Load() {
		udpNet = "udp4"
	}
	for _, addr := range addrs {
		if !s.enableIPv6.Load() && isIPv6HostPort(addr) {
			continue
		}
		udpAddr, err := net.ResolveUDPAddr(udpNet, addr)
		if err != nil || udpAddr.IP == nil || udpAddr.Port <= 0 || udpAddr.Port > 65535 {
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
		select {
		case <-s.quit:
			return
		default:
		}
		s.wg.Add(1)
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
	s.started.Store(true)
	loaded := 0
	if s.tablePath != "" {
		var err error
		loaded, err = s.table.Load(s.tablePath)
		if err != nil {
			log.Warn("Failed to load discovery routing table", "path", s.tablePath, "err", err)
		} else if loaded > 0 {
			log.Info("Loaded discovery routing table", "path", s.tablePath, "nodes", loaded)
		}
	}
	s.wg.Add(2)
	go s.readLoop()
	go s.maintainLoop()
	if loaded > 0 {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.pingAll()
		}()
	}
}

// Stop shuts down the service and waits for goroutines to finish. Safe to call multiple times.
func (s *Service) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		if s.quit != nil {
			close(s.quit)
		}
		if s.conn != nil {
			s.conn.Close()
		}
	})
	s.wg.Wait()
	if s.tablePath != "" && s.started.Load() {
		if err := s.table.Save(s.tablePath); err != nil {
			log.Warn("Failed to persist discovery routing table", "path", s.tablePath, "err", err)
		}
	}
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
		select {
		case s.packetSem <- struct{}{}:
		case <-s.quit:
			return
		default:
			continue
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		s.wg.Add(1)
		go func(payload []byte, addr *net.UDPAddr) {
			defer s.wg.Done()
			defer func() { <-s.packetSem }()
			s.handlePacket(payload, addr)
		}(pkt, from)
	}
}

func applySenderAddr(sender *Node, from *net.UDPAddr) {
	if ip4 := from.IP.To4(); ip4 != nil {
		sender.IP = ip4
	} else {
		sender.IPv6 = from.IP
		if sender.IP == nil {
			sender.IP = from.IP
		}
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

		// Reply with pong echoing our own networkID (java-tron Pong.Echo = networkId).
		if s.conn != nil {
			if err := s.conn.SendPong(from, s.localEndpoint(), s.networkID); err != nil {
				log.Debug("Pong send failed", "addr", from.String(), "err", err)
			}
		}
		if s.isBonded(from.IP, from.Port) {
			s.addOrProbeBucket(sender)
		} else {
			// Verify source address reachability with a reverse Ping->Pong bond
			// before inserting into the routing table or answering FindNode.
			_ = s.sendPingAndTrack(from, endpointFromUDPAddr(from))
		}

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

		// Require a matching pending outbound ping to block unsolicited table poisoning.
		key := addrKey(from.IP, from.Port)
		s.pendingPingsMu.Lock()
		pp, solicited := s.pendingPings[key]
		if solicited {
			delete(s.pendingPings, key)
			delete(s.pendingReplacements, key)
		}
		s.pendingPingsMu.Unlock()
		if !solicited {
			return
		}
		if rtt := time.Since(pp.sentAt); rtt >= 0 {
			sender.RTT = rtt
		}

		s.markBonded(from.IP, from.Port)
		s.removeSeed(from.IP, from.Port)
		s.addOrProbeBucket(sender)
		// Notify p2p server of new peer candidate
		if s.onNewPeer != nil {
			s.onNewPeer(from.String())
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
		// replies so spoofed UDP packets cannot use us as a reflection amplifier.
		if !s.isBonded(from.IP, from.Port) {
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
			targetIP := n.PreferIP(enableIPv6)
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
func (s *Service) maintainLoop() {
	defer s.wg.Done()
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
			n := entries[(start+i)%len(entries)]
			targetIP := n.PreferIP(enableIPv6)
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

// lookup asks the kademliaAlpha closest known nodes for neighbours of target.
func (s *Service) lookup(target []byte) {
	if s.conn == nil {
		return
	}
	enableIPv6 := s.enableIPv6.Load()
	localEP := s.localEndpoint()
	nodes := s.table.Closest(target, kademliaAlpha)
	for _, n := range nodes {
		targetIP := n.PreferIP(enableIPv6)
		if targetIP == nil || targetIP.IsUnspecified() {
			continue
		}
		udpAddr := &net.UDPAddr{IP: targetIP, Port: n.Port}
		s.recordPendingFindNode(targetIP, n.Port)
		_ = s.conn.SendFindNode(udpAddr, localEP, target)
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

// sendPingAndTrack sends a Ping to target and records it in pendingPings for
// liveness tracking. Stale entries are evicted by evictTimedOutPings.
func (s *Service) sendPingAndTrack(target *net.UDPAddr, remoteEP *discoverpb.Endpoint) error {
	if s.conn == nil || target == nil || target.IP == nil {
		return nil
	}
	key := addrKey(target.IP, target.Port)
	if key == "" {
		return nil
	}
	now := time.Now()
	s.pendingPingsMu.Lock()
	if s.pendingPings == nil {
		s.pendingPings = make(map[string]*pendingPing)
	}
	if _, exists := s.pendingPings[key]; !exists {
		if len(s.pendingPings) >= maxPendingPings {
			s.pendingPingsMu.Unlock()
			return nil
		}
		// Preserve the original sentAt for an already-pending ping so repeated
		// pings cannot defer dead-node eviction or block bucket replacement.
		s.pendingPings[key] = &pendingPing{sentAt: now, ip: target.IP, port: target.Port}
	}
	s.pendingPingsMu.Unlock()
	return s.conn.SendPing(target, s.localEndpoint(), remoteEP, s.networkID)
}

// addOrProbeBucket inserts candidate if its bucket has space; if the bucket is
// full, it records candidate as a replacement and pings the oldest entry so
// live incumbents are kept and dead ones are swapped out on pingTimeout.
func (s *Service) addOrProbeBucket(candidate *Node) {
	if candidate == nil {
		return
	}
	oldest, added := s.table.AddOrCheck(candidate)
	if added || oldest == nil {
		return
	}
	targetIP := oldest.PreferIP(s.enableIPv6.Load())
	if targetIP == nil || targetIP.IsUnspecified() {
		return
	}
	key := addrKey(targetIP, oldest.Port)
	if key == "" {
		return
	}
	s.pendingPingsMu.Lock()
	if s.pendingReplacements == nil {
		s.pendingReplacements = make(map[string]*Node)
	}
	_, alreadyPending := s.pendingReplacements[key]
	queued := false
	if !alreadyPending && len(s.pendingReplacements) < 256 {
		s.pendingReplacements[key] = candidate
		queued = true
	}
	s.pendingPingsMu.Unlock()
	if queued && s.conn != nil {
		udpAddr := &net.UDPAddr{IP: targetIP, Port: oldest.Port}
		_ = s.sendPingAndTrack(udpAddr, oldest.Endpoint())
	}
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
