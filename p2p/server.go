package p2p

import (
	"bufio"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tronprotocol/go-tron/p2p/discover"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

const (
	// defaultMaxConnectionsWithSameIP mirrors java-tron libp2p ChannelManager
	// (maxConnectionsWithSameIp = 2 from config.conf default).
	defaultMaxConnectionsWithSameIP = 2
	// maintainInterval is how often we check whether seed nodes need reconnection.
	maintainInterval = 10 * time.Second
	// defaultDialTimeout bounds the TCP-connect half of an outbound attempt.
	// The libp2p handshake has its own 10-second deadline after connect.
	defaultDialTimeout = 10 * time.Second
)

// errDuplicatePeer is returned by addPeerConn when the peer ID is already
// connected. Callers must close the connection.
var errDuplicatePeer = errors.New("duplicate peer")

// errAlreadyConnected is the cheap pre-dial result for an endpoint already in
// the peer map. Unlike errDuplicatePeer, it does not indicate that a remote
// node ID collided during handshake and is therefore routine discovery noise.
var errAlreadyConnected = errors.New("peer endpoint already connected")

// errTooManyFromSameIP is returned when an inbound peer exceeds the per-IP cap.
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

// defaultDialThrottleInterval is the minimum gap between outbound dial
// attempts to the same address. Picked to dampen the maintainCh thundering
// herd without making transient drops take minutes to recover.
const defaultDialThrottleInterval = 30 * time.Second

// applicationPeerRejectCooldown prevents discovery from reconnecting every
// few seconds to a peer that explicitly reported FORKED/FETCH_FAIL for our
// current historical range. Ordinary EOF/timeouts do not enter this cooldown.
const applicationPeerRejectCooldown = 30 * time.Minute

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
	ListenAddr     string    // "host:port" to listen on
	MaxPeers       int       // max peers allowed
	SeedNodes      []string  // explicit peers to dial (CLI --seednode)
	BootstrapNodes []string  // built-in fallback peers fed into Discovery.AddBootstrap (e.g. params.MainnetBootstrapNodes)
	Discovery      Discovery // optional; nil = no discovery
	// PeerCachePath stores recently successful outbound endpoints, one per line.
	// Empty disables persistence. Cached peers are attempted immediately after a
	// restart, before UDP discovery has to rebuild its in-memory routing table.
	PeerCachePath string

	// Libp2p handshake parameters. NodeID must be 64 bytes. If NetworkID or
	// Version is 0, defaults are applied (NetworkID=1, Version=Libp2pProtocolVersion).
	NodeID     []byte // 64-byte node identity
	NetworkID  int32  // network discriminator; 1 = mainnet
	Version    int32  // protocol version; defaults to Libp2pProtocolVersion
	ExternalIP string // IPv4 ASCII string used in HelloMessage.from.address
	Port       int32  // our TCP port, echoed in HelloMessage.from.port

	// MaxConnectionsWithSameIP caps inbound connections from a single remote IP.
	// 0 → default (2), matching java-tron ChannelManager.processPeer().
	MaxConnectionsWithSameIP int

	// DialThrottleInterval is the minimum gap between outbound dial attempts
	// to the same address. Zero ⇒ default (30s); negative ⇒ disabled.
	DialThrottleInterval time.Duration

	// DialTimeout bounds outbound TCP connection establishment. Zero or a
	// negative value uses the 10-second default.
	DialTimeout time.Duration
}

// Server manages TCP connections to peers.
type Server struct {
	config        ServerConfig
	handler       Handler
	listener      net.Listener
	peers         map[string]*Peer
	peerNodeIDs   map[string]string // remote libp2p node ID hex -> peer ID
	mu            sync.RWMutex
	quit          chan struct{}
	stopOnce      sync.Once
	wg            sync.WaitGroup
	connWG        sync.WaitGroup // connection setup and OnPeerConnected; admission guarded by mu
	maintainCh    chan struct{}  // signals the maintain loop to reconnect now
	maintainMu    sync.Mutex     // serializes reconnect rounds and candidate rotation
	maintainPos   int            // next peerCandidates index considered by maintainPeers
	dialLimiter   *dialLimiter   // per-addr outbound dial throttle; nil ⇒ disabled
	peerCacheMu   sync.Mutex
	cachedPeers   []string // most recently successful first; bounded by maxPersistedPeers
	rejectedPeers map[string]time.Time
}

// NewServer creates a new P2P server.
func NewServer(config ServerConfig, handler Handler) *Server {
	if config.MaxPeers <= 0 {
		config.MaxPeers = 30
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

	return &Server{
		config:        config,
		handler:       handler,
		peers:         make(map[string]*Peer),
		peerNodeIDs:   make(map[string]string),
		quit:          make(chan struct{}),
		maintainCh:    make(chan struct{}, 1),
		dialLimiter:   limiter,
		cachedPeers:   cachedPeers,
		rejectedPeers: make(map[string]time.Time),
	}
}

// Start begins listening and dials seed nodes.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.config.ListenAddr)
	if err != nil {
		return err
	}
	s.listener = ln
	log.Info("P2P listening", "addr", ln.Addr().String())

	s.wg.Add(2)
	go s.acceptLoop()
	go s.maintainLoop()

	// Operator-supplied seeds are direct connectivity requirements, not merely
	// discovery hints. Dial them immediately even when UDP discovery is enabled;
	// otherwise cached/discovered peers can occupy every slot before the first
	// periodic maintenance round reaches the explicit seeds.
	for _, addr := range s.config.SeedNodes {
		go func(addr string) {
			if err := s.AddPeer(addr); err != nil {
				log.Debug("Seed dial failed", "addr", addr, "err", err)
			}
		}(addr)
	}

	// Start discovery service if configured
	if s.config.Discovery != nil {
		s.config.Discovery.Start()
		s.config.Discovery.AddBootstrap(s.peerCandidates())
	}

	// The discovery table is intentionally in-memory, but a deployment restart
	// should not discard every endpoint that just completed TRON-Hello. Reconnect
	// only the small durable success set immediately; the normal 10-second loop
	// adds explicit seeds and static bootstraps without a startup dial storm.
	for _, addr := range s.cachedPeerSnapshot() {
		go func(addr string) {
			if err := s.AddPeer(addr); err != nil &&
				!errors.Is(err, errDialThrottled) &&
				!errors.Is(err, errAlreadyConnected) &&
				!errors.Is(err, errApplicationPeerRejected) &&
				!errors.Is(err, errPeerCapacity) {
				log.Debug("Cached peer reconnect failed", "addr", addr, "err", err)
			}
		}(addr)
	}

	return nil
}

// Stop shuts down the server and disconnects all peers. Safe to call multiple times.
func (s *Server) Stop() error {
	s.mu.Lock()
	s.stopOnce.Do(func() { close(s.quit) })
	s.mu.Unlock()
	if s.listener != nil {
		s.listener.Close()
	}

	// Stop discovery service if running
	if s.config.Discovery != nil {
		s.config.Discovery.Stop()
	}
	// Outbound reconnect goroutines are not owned by accept/maintainLoop.
	// Join admitted handshakes and application callbacks before taking the peer
	// snapshot, so none can access chain storage after Server.Stop returns.
	// Closing quit under mu prevents any later connWG.Add from racing Wait.
	s.connWG.Wait()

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

	s.wg.Wait()
	log.Info("P2P server stopped")
	return nil
}

// ListenAddr returns the actual listen address (useful when port is 0).
func (s *Server) ListenAddr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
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
	return &corepb.Endpoint{
		Address: append([]byte(nil), []byte(s.config.ExternalIP)...),
		Port:    s.config.Port,
		NodeId:  append([]byte(nil), s.config.NodeID...),
	}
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
	full := len(s.peers) >= s.peerLimitForAddrLocked(addr)
	_, connected := s.peers[addr]
	s.mu.RUnlock()
	if full {
		return errPeerCapacity
	}
	if connected {
		return errAlreadyConnected
	}
	if s.applicationPeerRejected(addr, time.Now()) {
		return errApplicationPeerRejected
	}
	if s.dialLimiter != nil && !s.dialLimiter.Allow(addr) {
		return errDialThrottled
	}
	conn, err := net.DialTimeout("tcp", addr, s.config.DialTimeout)
	if err != nil {
		return err
	}
	if err := s.addPeerConn(conn, addr, false); err != nil {
		conn.Close()
		return err
	}
	return nil
}

// AddDiscoveredPeer dials a candidate reported by UDP discovery. Repeated
// pongs commonly rediscover an address inside the dial cooldown, so throttle
// errors stay silent; other failures remain visible at debug level for peer
// population diagnostics.
func (s *Server) AddDiscoveredPeer(addr string) {
	if err := s.AddPeer(addr); err != nil &&
		!errors.Is(err, errDialThrottled) &&
		!errors.Is(err, errAlreadyConnected) &&
		!errors.Is(err, errApplicationPeerRejected) &&
		!errors.Is(err, errPeerCapacity) {
		log.Debug("Discovery peer dial failed", "addr", addr, "err", err)
	}
}

// performLibp2pHandshake runs the libp2p HANDSHAKE_HELLO exchange on a raw
// connection. On success, the conn is ready for application-layer messages.
// On failure, it sends a DISCONNECT and returns an error — caller must close.
func (s *Server) performLibp2pHandshake(conn net.Conn) (*p2ppb.HelloMessage, error) {
	// Deadline so a hung peer can't stall us forever.
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	defer conn.SetDeadline(time.Time{}) //nolint:errcheck

	localEP := &corepb.Endpoint{
		Address: []byte(s.config.ExternalIP),
		Port:    s.config.Port,
		NodeId:  s.config.NodeID,
	}

	// Send our HANDSHAKE_HELLO.
	hello := BuildHelloMessage(localEP, s.config.NetworkID, 0)
	helloPayload, err := EncodeHello(hello)
	if err != nil {
		return nil, fmt.Errorf("encode hello: %w", err)
	}
	if err := WriteMsg(conn, MsgLibp2pHello, helloPayload); err != nil {
		return nil, fmt.Errorf("send hello: %w", err)
	}

	// Read peer's response — must be either HANDSHAKE_HELLO or DISCONNECT.
	code, payload, err := ReadMsg(conn)
	if err != nil {
		return nil, fmt.Errorf("read hello: %w", err)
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
		return nil, fmt.Errorf("expected HELLO, got code %#x", code)
	}
	peerHello, err := ParseHello(payload)
	if err != nil {
		return nil, fmt.Errorf("parse hello: %w", err)
	}
	reason := ValidateHello(peerHello, s.config.NetworkID, s.config.Version, time.Now())
	if reason != p2ppb.DisconnectReason_PEER_QUITING { // 0 = accept
		// Send disconnect back so peer knows why.
		dm := BuildDisconnect(reason)
		body, _ := EncodeDisconnect(dm)
		_ = WriteMsg(conn, MsgLibp2pDisconnect, body)
		return nil, fmt.Errorf("reject peer: %v", reason)
	}
	return peerHello, nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return
			default:
				log.Warn("P2P accept error", "err", err)
				continue
			}
		}
		addr := conn.RemoteAddr().String()
		if err := s.addPeerConn(conn, addr, true); err != nil {
			log.Debug("Peer rejected", "addr", addr, "err", err)
			conn.Close()
		}
	}
}

func (s *Server) addPeerConn(conn net.Conn, id string, inbound bool) error {
	// Capacity + dedup + per-IP cap check BEFORE expensive handshake.
	s.mu.Lock()
	select {
	case <-s.quit:
		s.mu.Unlock()
		return net.ErrClosed
	default:
	}
	s.connWG.Add(1)
	defer s.connWG.Done()
	if len(s.peers) >= s.peerLimitForAddrLocked(id) {
		s.mu.Unlock()
		return errPeerCapacity
	}
	if _, exists := s.peers[id]; exists {
		s.mu.Unlock()
		return errDuplicatePeer
	}
	if inbound {
		remoteHost, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
		if s.countInboundFromIPLocked(remoteHost) >= s.config.MaxConnectionsWithSameIP {
			s.mu.Unlock()
			return errTooManyFromSameIP
		}
	}
	s.mu.Unlock()

	// Libp2p handshake on the raw conn — before peer is registered.
	peerHello, err := s.performLibp2pHandshake(conn)
	if err != nil {
		return err
	}
	remoteNodeID := helloNodeIDKey(peerHello)
	if remoteNodeID != "" && remoteNodeID == nodeIDKey(s.config.NodeID) {
		_ = writePostHandshakeDisconnect(conn, p2ppb.DisconnectReason_DUPLICATE_PEER)
		return errDuplicatePeer
	}

	// Re-check capacity/dedup/per-IP under lock (another peer may have joined meanwhile).
	s.mu.Lock()
	select {
	case <-s.quit:
		s.mu.Unlock()
		return net.ErrClosed
	default:
	}
	if len(s.peers) >= s.peerLimitForAddrLocked(id) {
		s.mu.Unlock()
		_ = writePostHandshakeDisconnect(conn, p2ppb.DisconnectReason_TOO_MANY_PEERS)
		return errPeerCapacity
	}
	if _, exists := s.peers[id]; exists {
		s.mu.Unlock()
		_ = writePostHandshakeDisconnect(conn, p2ppb.DisconnectReason_DUPLICATE_PEER)
		return errDuplicatePeer
	}
	if existing, exists := s.peerNodeIDs[remoteNodeID]; remoteNodeID != "" && exists {
		s.mu.Unlock()
		_ = writePostHandshakeDisconnect(conn, p2ppb.DisconnectReason_DUPLICATE_PEER)
		log.Info("Peer rejected duplicate node ID", "addr", id, "existing", existing)
		return errDuplicatePeer
	}
	if inbound {
		remoteHost, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
		if s.countInboundFromIPLocked(remoteHost) >= s.config.MaxConnectionsWithSameIP {
			s.mu.Unlock()
			_ = writePostHandshakeDisconnect(conn, p2ppb.DisconnectReason_TOO_MANY_PEERS_WITH_SAME_IP)
			return errTooManyFromSameIP
		}
	}
	p := NewPeer(conn, id, inbound, s)
	p.remoteNodeID = remoteNodeID
	s.peers[id] = p
	if remoteNodeID != "" {
		s.peerNodeIDs[remoteNodeID] = id
	}
	s.mu.Unlock()

	p.Start()
	s.handler.OnPeerConnected(p)
	return nil
}

// peerLimitForAddrLocked reserves one connection slot for every distinct,
// valid explicit seed that is not connected yet. Non-seed discovery and cache
// dials therefore cannot crowd operator-supplied archive peers out during the
// concurrent startup dial burst. The caller must hold s.mu for reading.
func (s *Server) isSeedNode(addr string) bool {
	if s == nil || addr == "" {
		return false
	}
	for _, seed := range s.config.SeedNodes {
		if seed == addr {
			return true
		}
	}
	return false
}

func (s *Server) peerLimitForAddrLocked(addr string) int {
	limit := s.config.MaxPeers
	if limit <= 0 {
		return 0
	}
	if s.isSeedNode(addr) {
		return limit
	}

	missing := 0
	seen := make(map[string]struct{}, len(s.config.SeedNodes))
	for _, seed := range s.config.SeedNodes {
		if !validCachedPeerAddress(seed) {
			continue
		}
		if _, duplicate := seen[seed]; duplicate {
			continue
		}
		seen[seed] = struct{}{}
		if _, connected := s.peers[seed]; !connected {
			missing++
		}
	}
	if missing >= limit {
		return 0
	}
	return limit - missing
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
	if addr := applicationPeerAddress(peer, from); addr != "" {
		s.rejectApplicationPeer(addr, time.Now().Add(applicationPeerRejectCooldown))
		s.forgetPeer(addr)
	}
}

// QuarantineSyncPeer temporarily suppresses outbound reconnects to a non-seed
// peer that dropped a sync request before returning any chain inventory or
// block data (for example, a pruned peer advertising lowestBlockNum=0 that
// closes TCP with bare EOF on historical heights). Explicit operator
// SeedNodes are not quarantined by silent disconnects.
// Returns true if the endpoint was placed in quarantine.
func (s *Server) QuarantineSyncPeer(peer *Peer, from *corepb.Endpoint) bool {
	if s == nil || peer == nil {
		return false
	}
	addr := applicationPeerAddress(peer, from)
	if addr == "" || s.isSeedNode(addr) {
		return false
	}
	s.rejectApplicationPeer(addr, time.Now().Add(applicationPeerRejectCooldown))
	s.forgetPeer(addr)
	return true
}

func (s *Server) rejectApplicationPeer(addr string, until time.Time) {
	now := time.Now()
	s.peerCacheMu.Lock()
	if len(s.rejectedPeers) >= 256 {
		for k, exp := range s.rejectedPeers {
			if !now.Before(exp) {
				delete(s.rejectedPeers, k)
			}
		}
	}
	s.rejectedPeers[addr] = until
	s.peerCacheMu.Unlock()
}

func (s *Server) applicationPeerRejected(addr string, now time.Time) bool {
	s.peerCacheMu.Lock()
	defer s.peerCacheMu.Unlock()
	until, ok := s.rejectedPeers[addr]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(s.rejectedPeers, addr)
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

// removePeer removes a peer from the map (called on disconnect) and nudges
// the maintain loop to reconnect to seeds if needed.
func (s *Server) removePeer(id string) {
	s.mu.Lock()
	if p := s.peers[id]; p != nil && p.remoteNodeID != "" {
		delete(s.peerNodeIDs, p.remoteNodeID)
	}
	delete(s.peers, id)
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

func writePostHandshakeDisconnect(conn net.Conn, reason p2ppb.DisconnectReason) error {
	dm := BuildDisconnect(reason)
	payload, err := EncodeDisconnect(dm)
	if err != nil {
		return err
	}
	body, err := WrapPostHandshake(MsgLibp2pDisconnect, payload)
	if err != nil {
		return err
	}
	return WriteFrameBody(conn, body)
}

// countInboundFromIPLocked counts active inbound peers whose remote host equals
// remoteHost. Must be called with s.mu held at least for reading.
func (s *Server) countInboundFromIPLocked(remoteHost string) int {
	count := 0
	for id, p := range s.peers {
		if !p.Inbound() {
			continue
		}
		host, _, _ := net.SplitHostPort(id)
		if host == remoteHost {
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
	for {
		select {
		case <-s.quit:
			return
		case <-ticker.C:
			s.maintainPeers()
		case <-s.maintainCh:
			s.maintainPeers()
		}
	}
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
	current := len(s.peers)
	connected := make(map[string]bool, len(s.peers))
	for id := range s.peers {
		connected[id] = true
	}
	s.mu.RUnlock()

	if current >= s.config.MaxPeers {
		return
	}

	remaining := s.config.MaxPeers - current
	start := s.maintainPos % len(candidates)
	considered := 0
	for considered < len(candidates) && remaining > 0 {
		idx := (start + considered) % len(candidates)
		addr := candidates[idx]
		considered++
		if connected[addr] {
			continue
		}
		remaining--
		go func(a string) {
			if err := s.AddPeer(a); err != nil &&
				!errors.Is(err, errDialThrottled) &&
				!errors.Is(err, errAlreadyConnected) &&
				!errors.Is(err, errApplicationPeerRejected) &&
				!errors.Is(err, errPeerCapacity) {
				log.Debug("Configured peer reconnect failed", "addr", a, "err", err)
			}
		}(addr)
	}
	// A failed asynchronous dial still consumed this round's tentative slot.
	// Move the starting point past every candidate considered so a permanently
	// incompatible prefix cannot starve later bootstrap or cache fallbacks.
	s.maintainPos = (start + considered) % len(candidates)
}

func (s *Server) cachedPeerSnapshot() []string {
	s.peerCacheMu.Lock()
	defer s.peerCacheMu.Unlock()
	return append([]string(nil), s.cachedPeers...)
}

// peerCandidates returns a deterministic, deduplicated reconnect order:
// operator-supplied seeds, recently successful endpoints, then static network
// bootstraps. Keeping the durable set in the middle preserves explicit operator
// priority while preferring known-good peers over a cold public seed sweep.
func (s *Server) peerCandidates() []string {
	cached := s.cachedPeerSnapshot()
	capacity := len(s.config.SeedNodes) + len(cached) + len(s.config.BootstrapNodes)
	out := make([]string, 0, capacity)
	seen := make(map[string]struct{}, capacity)
	for _, group := range [][]string{s.config.SeedNodes, cached, s.config.BootstrapNodes} {
		for _, addr := range group {
			if _, ok := seen[addr]; ok {
				continue
			}
			seen[addr] = struct{}{}
			out = append(out, addr)
		}
	}
	return out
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

// --- Server implements Handler to intercept disconnect events ---

func (s *Server) OnPeerConnected(p *Peer) {
	s.handler.OnPeerConnected(p)
}

func (s *Server) OnPeerDisconnected(p *Peer) {
	s.removePeer(p.ID())
	s.handler.OnPeerDisconnected(p)
}

func (s *Server) OnMessage(p *Peer, code byte, payload []byte) {
	s.handler.OnMessage(p, code, payload)
}
