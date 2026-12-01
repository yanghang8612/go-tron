package discover

import (
	"bytes"
	"crypto/rand"
	"net"
	"strconv"
	"sync"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	discoverpb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

var log = gtronlog.NewModule("p2p/discover")

const (
	discoverCycle   = 7200 * time.Millisecond // libp2p KademliaOptions.DISCOVER_CYCLE
	pingInterval    = 60 * time.Second        // how often we re-ping table nodes to refresh liveness
	pingTimeout     = 15 * time.Second        // libp2p KadService.pingTimeout
	findNodeTTL     = 30 * time.Second        // window during which Neighbours replies are accepted
	kademliaAlpha   = 3                       // libp2p KademliaOptions.ALPHA
	kademliaMaxLoop = 5                       // libp2p KademliaOptions.MAX_LOOP_NUM
	kademliaWait    = 100 * time.Millisecond  // libp2p KademliaOptions.WAIT_TIME
	maxUDPPacket    = 2048                    // libp2p P2pPacketDecoder.MAXSIZE
)

// Service is the discovery service that maintains the routing table and discovers
// new peers via the TRON UDP discovery protocol.
type Service struct {
	conn      *Conn
	table     *Table
	localID   []byte
	networkID int32
	localEP   *discoverpb.Endpoint
	onNewPeer func(addr string) // called when a new reachable peer is discovered
	quit      chan struct{}
	wg        sync.WaitGroup
	seeds     []*net.UDPAddr // bootstrap addresses we keep re-pinging until their pong installs real nodeIDs
	seedsMu   sync.Mutex

	lookupCycle         int
	tablePath           string
	pendingPings        map[string]*pendingPing
	pendingReplacements map[string]*Node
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
	conn, err := NewConn(listenAddr)
	if err != nil {
		return nil, err
	}

	host, portStr, _ := net.SplitHostPort(listenAddr)
	port, _ := strconv.Atoi(portStr)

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

	return &Service{
		conn:             conn,
		table:            NewTable(nodeID),
		localID:          nodeID,
		networkID:        networkID,
		localEP:          localEP,
		onNewPeer:        onNewPeer,
		quit:                make(chan struct{}),
		pendingPings:        make(map[string]*pendingPing),
		pendingReplacements: make(map[string]*Node),
		pendingFindNodes:    make(map[string]time.Time),
	}, nil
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
	parsed := net.ParseIP(ip)
	if parsed == nil {
		return
	}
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
	parsed := net.ParseIP(ip)
	if parsed == nil || parsed.To4() != nil {
		return
	}
	s.localEP.AddressIpv6 = []byte(parsed.String())
}

// AddBootstrap records seed node addresses and sends them initial pings.
// Seeds are kept separately from the routing table; they are re-pinged on each
// maintenance cycle until a pong arrives and the real nodeID is installed by
// the normal MsgPong handling path.
func (s *Service) AddBootstrap(addrs []string) {
	for _, addr := range addrs {
		udpAddr, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			continue
		}
		s.seedsMu.Lock()
		s.seeds = append(s.seeds, udpAddr)
		s.seedsMu.Unlock()

		// Send initial ping. The remote endpoint node_id is unknown at this point;
		// receivers ignore the remote endpoint's nodeId so a placeholder is fine.
		remoteEP := &discoverpb.Endpoint{
			Port: int32(udpAddr.Port),
		}
		if ip4 := udpAddr.IP.To4(); ip4 != nil {
			remoteEP.Address = []byte(ip4.String())
		} else {
			remoteEP.AddressIpv6 = []byte(udpAddr.IP.String())
		}
		go func(ua *net.UDPAddr, ep *discoverpb.Endpoint) {
			if err := s.sendPingAndTrack(ua, ep); err != nil {
				log.Debug("Seed ping failed", "addr", ua.String(), "err", err)
			}
		}(udpAddr, remoteEP)
	}
}

// Start begins the discovery service background goroutines.
func (s *Service) Start() {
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
		go s.pingAll()
	}
}

// Stop shuts down the service and waits for goroutines to finish.
func (s *Service) Stop() {
	close(s.quit)
	s.conn.Close()
	s.wg.Wait()
	if s.tablePath != "" {
		if err := s.table.Save(s.tablePath); err != nil {
			log.Warn("Failed to persist discovery routing table", "path", s.tablePath, "err", err)
		}
	}
}

// readLoop reads incoming UDP datagrams and handles them.
func (s *Service) readLoop() {
	defer s.wg.Done()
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
		// Copy slice before handing off to goroutine
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		go s.handlePacket(pkt, from)
	}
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

	switch msgType {
	case MsgPing:
		var ping discoverpb.PingMessage
		if err := proto.Unmarshal(payload, &ping); err != nil {
			return
		}
		if ping.Version != s.networkID {
			return
		}
		sender := EndpointToNode(ping.From)
		if sender == nil {
			return
		}
		sender.IP = from.IP
		sender.Port = from.Port
		if !ValidNode(sender) || bytes.Equal(sender.ID, s.localID) {
			return
		}

		// Reply with pong echoing our own networkID (java-tron Pong.Echo = networkId).
		if s.conn != nil {
			if err := s.conn.SendPong(from, s.localEP, s.networkID); err != nil {
				log.Debug("Pong send failed", "addr", from.String(), "err", err)
			}
		}
		s.addOrProbeBucket(sender)

	case MsgPong:
		var pong discoverpb.PongMessage
		if err := proto.Unmarshal(payload, &pong); err != nil {
			return
		}
		if pong.Echo != s.networkID {
			return
		}
		sender := EndpointToNode(pong.From)
		if sender == nil {
			return
		}
		sender.IP = from.IP
		sender.Port = from.Port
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

		s.addOrProbeBucket(sender)
		// Notify p2p server of new peer candidate
		if s.onNewPeer != nil {
			s.onNewPeer(from.String())
		}

	case MsgFindNode:
		var fn discoverpb.FindNeighbours
		if err := proto.Unmarshal(payload, &fn); err != nil {
			return
		}
		if fn.From == nil || len(fn.TargetId) != NodeIDLen {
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
			s.conn.SendNeighboursWithTimestamp(from, s.localEP, eps, fn.Timestamp) //nolint:errcheck
		}

	case MsgNeighbours:
		var nb discoverpb.Neighbours
		if err := proto.Unmarshal(payload, &nb); err != nil {
			return
		}
		if nb.From == nil || len(nb.Neighbours) > BucketSize {
			return
		}
		if !s.consumePendingFindNode(from.IP, from.Port) {
			return
		}
		for _, ep := range nb.Neighbours {
			n := EndpointToNode(ep)
			if !ValidNode(n) || bytes.Equal(n.ID, s.localID) {
				continue
			}
			// Ping each valid neighbour first; add to table only after a solicited Pong confirms liveness.
			udpAddr := &net.UDPAddr{IP: n.IP, Port: n.Port}
			go func(ua *net.UDPAddr, node *Node) {
				s.sendPingAndTrack(ua, node.Endpoint()) //nolint:errcheck
			}(udpAddr, n)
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

// pingAll sends pings to all known nodes to refresh liveness, and also re-pings
// stored bootstrap seeds so the bootstrap path isn't lost if the first attempt
// failed before the pong installed the real nodeID.
func (s *Service) pingAll() {
	nodes := s.table.Closest(s.localID, 256)
	for _, n := range nodes {
		if n.IP == nil {
			continue
		}
		udpAddr := &net.UDPAddr{IP: n.IP, Port: n.Port}
		go s.sendPingAndTrack(udpAddr, n.Endpoint()) //nolint:errcheck
	}

	s.seedsMu.Lock()
	seeds := append([]*net.UDPAddr(nil), s.seeds...)
	s.seedsMu.Unlock()
	for _, ua := range seeds {
		remoteEP := &discoverpb.Endpoint{
			Port: int32(ua.Port),
		}
		if ip4 := ua.IP.To4(); ip4 != nil {
			remoteEP.Address = []byte(ip4.String())
		} else {
			remoteEP.AddressIpv6 = []byte(ua.IP.String())
		}
		go s.sendPingAndTrack(ua, remoteEP) //nolint:errcheck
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
	nodes := s.table.Closest(target, kademliaAlpha)
	for _, n := range nodes {
		if n.IP == nil {
			continue
		}
		udpAddr := &net.UDPAddr{IP: n.IP, Port: n.Port}
		s.recordPendingFindNode(n.IP, n.Port)
		go s.conn.SendFindNode(udpAddr, s.localEP, target) //nolint:errcheck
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
	if s.conn == nil || target == nil {
		return nil
	}
	key := addrKey(target.IP, target.Port)
	s.pendingPingsMu.Lock()
	s.pendingPings[key] = &pendingPing{sentAt: time.Now(), ip: target.IP, port: target.Port}
	s.pendingPingsMu.Unlock()
	return s.conn.SendPing(target, s.localEP, remoteEP, s.networkID)
}

// addOrProbeBucket inserts candidate if its bucket has space; if the bucket is
// full, it records candidate as a replacement and pings the oldest entry so
// live incumbents are kept and dead ones are swapped out on pingTimeout.
func (s *Service) addOrProbeBucket(candidate *Node) {
	if candidate == nil {
		return
	}
	oldest, added := s.table.AddOrCheck(candidate)
	if added || oldest == nil || oldest.IP == nil {
		return
	}
	key := addrKey(oldest.IP, oldest.Port)
	if key == "" {
		return
	}
	s.pendingPingsMu.Lock()
	if s.pendingReplacements == nil {
		s.pendingReplacements = make(map[string]*Node)
	}
	_, alreadyPending := s.pendingReplacements[key]
	if !alreadyPending && len(s.pendingReplacements) < 256 {
		s.pendingReplacements[key] = candidate
	}
	s.pendingPingsMu.Unlock()
	if !alreadyPending && s.conn != nil {
		udpAddr := &net.UDPAddr{IP: oldest.IP, Port: oldest.Port}
		go s.sendPingAndTrack(udpAddr, oldest.Endpoint()) //nolint:errcheck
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
		}
		if item.repl != nil {
			s.table.Add(item.repl)
		}
	}
}

// randomBytes returns n cryptographically random bytes.
func randomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}
