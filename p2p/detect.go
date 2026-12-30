package p2p

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net"
	"sort"
	"strconv"
	"sync"
	"time"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

const (
	// defaultStatusProbeTimeout matches libp2p NodeDetectService.NODE_DETECT_TIMEOUT (2s).
	defaultStatusProbeTimeout = 2 * time.Second
	detectorCycleDefault      = 5 * time.Second
	detectorMinRefresh        = 30 * time.Second
	detectorMaxNodes          = 300
	detectorMaxBatch          = 10
	detectorBadTTL            = time.Hour
	detectorBadMax            = 5000
)

// StatusProbeResult holds the decoded StatusMessage (0xFC) response and
// measured TCP round-trip time from an active peer status probe.
type StatusProbeResult struct {
	Status            *p2ppb.StatusMessage
	RTT               time.Duration
	RemainConnections int32
}

// ProbeStatus performs a one-shot libp2p STATUS (0xFC) handshake-free probe
// against addr and closes the socket immediately afterward. The version
// argument is retained for compatibility. Java leaves STATUS.version unset.
func ProbeStatus(
	addr string,
	localEP *corepb.Endpoint,
	networkID, version, maxConn, curConn int32,
	timeout time.Duration,
) (*StatusProbeResult, error) {
	return ProbeStatusCtx(context.Background(), addr, localEP, networkID, version, maxConn, curConn, timeout)
}

// ProbeStatusCtx is the context-aware variant of ProbeStatus.
func ProbeStatusCtx(
	ctx context.Context,
	addr string,
	localEP *corepb.Endpoint,
	networkID, version, maxConn, curConn int32,
	timeout time.Duration,
) (*StatusProbeResult, error) {
	return probeStatusCtx(ctx, "tcp", addr, localEP, networkID, maxConn, curConn, timeout)
}

func probeStatusCtx(
	ctx context.Context,
	network string,
	addr string,
	localEP *corepb.Endpoint,
	networkID, maxConn, curConn int32,
	timeout time.Duration,
) (*StatusProbeResult, error) {
	if matchesEndpoint(addr, localEP) {
		return nil, errDuplicatePeer
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = defaultStatusProbeTimeout
	}
	if network == "" {
		network = "tcp"
	}
	// Share a single absolute deadline across TCP connect and STATUS I/O
	// (matching libp2p 2.3.0 OutboundStatusTimeoutHandler).
	deadline := time.Now().Add(timeout)
	dialer := &net.Dialer{Deadline: deadline}
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	// Abort post-connect STATUS WriteMsg/ReadMsgLimit immediately when ctx is
	// cancelled (e.g. during Server.Stop) instead of waiting out the 2s deadline.
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopCancel()
	_ = conn.SetDeadline(deadline)

	return exchangeStatus(conn, localEP, networkID, maxConn, curConn)
}

func exchangeStatus(conn net.Conn, localEP *corepb.Endpoint, networkID, maxConn, curConn int32) (*StatusProbeResult, error) {
	req := BuildStatusMessage(localEP, networkID, maxConn, curConn)
	payload, err := EncodeStatus(req)
	if err != nil {
		return nil, fmt.Errorf("encode status: %w", err)
	}
	start := time.Now()
	if err := WriteMsg(conn, MsgLibp2pStatus, payload); err != nil {
		return nil, fmt.Errorf("send status: %w", err)
	}
	TCPTraffic.AddOut(varint32Size(uint32(1+len(payload))) + 1 + len(payload))
	code, respPayload, err := ReadMsgLimit(conn, MaxHandshakeMessageSize)
	if err != nil {
		return nil, fmt.Errorf("read status: %w", err)
	}
	TCPTraffic.AddIn(varint32Size(uint32(1+len(respPayload))) + 1 + len(respPayload))
	if code != MsgLibp2pStatus {
		return nil, fmt.Errorf("expected STATUS (0x%02x), got 0x%02x", MsgLibp2pStatus, code)
	}
	resp, err := ParseStatus(respPayload)
	if err != nil {
		return nil, err
	}
	if !ValidateStatus(resp) {
		return nil, fmt.Errorf("invalid status sender endpoint")
	}
	if localEP != nil && bytes.Equal(resp.From.NodeId, localEP.NodeId) {
		return nil, errDuplicatePeer
	}
	if resp.NetworkId != networkID {
		return nil, fmt.Errorf("status network mismatch: got %d want %d", resp.NetworkId, networkID)
	}
	remain64 := int64(resp.MaxConnections) - int64(resp.CurrentConnections)
	if remain64 < 0 {
		remain64 = 0
	} else if remain64 > math.MaxInt32 {
		remain64 = math.MaxInt32
	}
	return &StatusProbeResult{
		Status:            resp,
		RTT:               time.Since(start),
		RemainConnections: int32(remain64),
	}, nil
}

// ProbePeerStatus queries a remote endpoint's libp2p STATUS (0xFC) using this
// server's local identity, network ID and current connection counts.
func (s *Server) ProbePeerStatus(addr string, timeout time.Duration) (*StatusProbeResult, error) {
	return s.ProbePeerStatusCtx(context.Background(), addr, timeout)
}

// ProbePeerStatusCtx is the context-aware variant of ProbePeerStatus.
func (s *Server) ProbePeerStatusCtx(ctx context.Context, addr string, timeout time.Duration) (*StatusProbeResult, error) {
	if s == nil {
		return nil, fmt.Errorf("nil p2p server")
	}
	s.mu.RLock()
	self := s.isLocalLocked(addr)
	s.mu.RUnlock()
	if self {
		return nil, errDuplicatePeer
	}
	if !s.config.EnableIPv6 && isIPv6HostPort(addr) {
		return nil, fmt.Errorf("ipv6 disabled")
	}
	return probeStatusCtx(
		ctx,
		s.tcpNetwork(),
		addr,
		s.LocalEndpoint(),
		s.config.NetworkID,
		int32(s.config.MaxPeers),
		int32(s.PeerCount()),
		timeout,
	)
}

func matchesEndpoint(addr string, ep *corepb.Endpoint) bool {
	if ep == nil {
		return false
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port != strconv.Itoa(int(ep.Port)) {
		return false
	}
	h := normalizeHost(host)
	return h != "" && (h == normalizeHost(string(ep.Address)) || h == normalizeHost(string(ep.AddressIpv6)))
}

// Snapshot local addresses once for wildcard listeners. Candidate selection
// must not resolve hostnames or enumerate interfaces while holding Server.mu.
func localInterfaceIPs(listen string) map[string]bool {
	host, _, err := net.SplitHostPort(listen)
	if err != nil || (host != "" && !net.ParseIP(host).IsUnspecified()) {
		return nil
	}
	ips := make(map[string]bool)
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if ip, _, err := net.ParseCIDR(a.String()); err == nil {
			ips[ip.String()] = true
		}
	}
	return ips
}

func (s *Server) isLocalLocked(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	host = normalizeHost(host)
	listen := s.config.ListenAddr
	if s.listener != nil {
		listen = s.listener.Addr().String()
	}
	lh, lp, _ := net.SplitHostPort(listen)
	if port == lp {
		if host == normalizeHost(lh) || s.localIPs[host] {
			return true
		}
		if s.localIPs != nil && net.ParseIP(host).IsLoopback() {
			return true
		}
		if host == "localhost" && (s.localIPs != nil || net.ParseIP(lh).IsLoopback()) {
			return true
		}
	}
	if s.config.Port > 0 {
		lp = strconv.Itoa(int(s.config.Port))
	}
	return host != "" && port == lp && (host == normalizeHost(s.config.ExternalIP) || host == normalizeHost(s.config.ExternalIPv6))
}

func (s *Server) excludeLocal(addrs []string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []string
	for _, addr := range addrs {
		if !s.isLocalLocked(addr) {
			out = append(out, addr)
		}
	}
	return out
}

type nodeDetectStat struct {
	dnsOnly    bool
	addr       string
	lastProbed time.Time
	remain     int32
	rtt        time.Duration
	ok         bool
}

// NodeDetector asynchronously probes candidate peers using libp2p STATUS (0xFC)
// and ranks connectable endpoints with remaining slots by lowest RTT.
// Mirrors libp2p:2.2.9 NodeDetectService.
type NodeDetector struct {
	probe    func(ctx context.Context, addr string) (*StatusProbeResult, error)
	interval time.Duration

	mu       sync.Mutex
	stats    map[string]*nodeDetectStat
	bad      map[string]time.Time
	ctx      context.Context
	cancel   context.CancelFunc
	quit     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewNodeDetector constructs a background detector using probe to query remote
// endpoints.
func NewNodeDetector(probe func(addr string) (*StatusProbeResult, error)) *NodeDetector {
	var wrap func(context.Context, string) (*StatusProbeResult, error)
	if probe != nil {
		wrap = func(_ context.Context, addr string) (*StatusProbeResult, error) {
			return probe(addr)
		}
	}
	return NewNodeDetectorContext(wrap)
}

// NewNodeDetectorContext constructs a background detector whose probe receives
// a context cancelled on Stop().
func NewNodeDetectorContext(probe func(ctx context.Context, addr string) (*StatusProbeResult, error)) *NodeDetector {
	ctx, cancel := context.WithCancel(context.Background())
	return &NodeDetector{
		probe:    probe,
		interval: detectorCycleDefault,
		stats:    make(map[string]*nodeDetectStat),
		bad:      make(map[string]time.Time),
		ctx:      ctx,
		cancel:   cancel,
		quit:     make(chan struct{}),
	}
}

// Start launches the periodic STATUS probe loop.
func (d *NodeDetector) Start() {
	if d == nil {
		return
	}
	interval := d.interval
	if interval <= 0 {
		interval = detectorCycleDefault
	}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		d.ProbeOnce(time.Now(), detectorMaxBatch)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				d.ProbeOnce(time.Now(), detectorMaxBatch)
			case <-d.quit:
				return
			}
		}
	}()
}

// Stop terminates the detector loop and waits for any in-flight probes.
func (d *NodeDetector) Stop() {
	if d == nil {
		return
	}
	d.stopOnce.Do(func() {
		close(d.quit)
		if d.cancel != nil {
			d.cancel()
		}
	})
	d.wg.Wait()
}

func normalizeDetectAddr(addr string) string {
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return ""
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 || port > 65535 {
		return ""
	}
	nh := normalizeHost(host)
	if nh == "" {
		return ""
	}
	return net.JoinHostPort(nh, strconv.Itoa(port))
}

// AddCandidates queues candidate host:port addresses for probing unless they are
// already tracked or currently quarantined in the bad-node cache.
func (d *NodeDetector) AddCandidates(addrs []string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.addCandidatesLocked(addrs, false)
}

// Remove DNS-only candidates withdrawn by a successful refresh. In-flight
// probes for removed entries are discarded by ProbeOnce's identity check.
func (d *NodeDetector) replaceDNSCandidates(addrs []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	keep := make(map[string]bool, len(addrs))
	for _, addr := range addrs {
		keep[normalizeDetectAddr(addr)] = true
	}
	for addr, st := range d.stats {
		if st.dnsOnly && !keep[addr] {
			delete(d.stats, addr)
		}
	}
	d.addCandidatesLocked(addrs, true)
}

func (d *NodeDetector) addCandidatesLocked(addrs []string, dnsOnly bool) {
	now := time.Now()
	for _, addr := range addrs {
		normAddr := normalizeDetectAddr(addr)
		if normAddr == "" {
			continue
		}
		if st, exists := d.stats[normAddr]; exists {
			if !dnsOnly {
				st.dnsOnly = false
			}
			continue
		}
		if exp, isBad := d.bad[normAddr]; isBad {
			if now.Before(exp) {
				continue
			}
			delete(d.bad, normAddr)
		}
		if len(d.stats) >= detectorMaxNodes {
			// Evict one full-capacity (remain == 0) stale entry if present so
			// full nodes cannot permanently starve new candidates.
			var evictKey string
			var oldestProbed time.Time
			for k, st := range d.stats {
				if st.ok && st.remain <= 0 {
					if evictKey == "" || st.lastProbed.Before(oldestProbed) {
						evictKey = k
						oldestProbed = st.lastProbed
					}
				}
			}
			if evictKey == "" {
				break
			}
			delete(d.stats, evictKey)
		}
		d.stats[normAddr] = &nodeDetectStat{addr: normAddr, dnsOnly: dnsOnly}
	}
}

// ProbeOnce probes up to maxBatch unprobed or stale candidates concurrently.
func (d *NodeDetector) ProbeOnce(now time.Time, maxBatch int) {
	if d == nil || d.probe == nil {
		return
	}
	if maxBatch <= 0 {
		maxBatch = detectorMaxBatch
	}

	d.mu.Lock()
	var due []*nodeDetectStat
	for _, st := range d.stats {
		if st.lastProbed.IsZero() || now.Sub(st.lastProbed) >= detectorMinRefresh {
			due = append(due, st)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		return due[i].lastProbed.Before(due[j].lastProbed)
	})
	if len(due) > maxBatch {
		due = due[:maxBatch]
	}
	type probeTarget struct {
		addr string
		orig *nodeDetectStat
	}
	targets := make([]probeTarget, len(due))
	for i, st := range due {
		targets[i] = probeTarget{addr: st.addr, orig: st}
		st.lastProbed = now
	}
	baseCtx := d.ctx
	d.mu.Unlock()
	if baseCtx == nil {
		baseCtx = context.Background()
	}

	if len(targets) == 0 {
		return
	}

	type outcome struct {
		addr string
		orig *nodeDetectStat
		res  *StatusProbeResult
		err  error
	}
	results := make(chan outcome, len(targets))
	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(target probeTarget) {
			defer wg.Done()
			res, err := d.probe(baseCtx, target.addr)
			results <- outcome{addr: target.addr, orig: target.orig, res: res, err: err}
		}(t)
	}
	wg.Wait()
	close(results)

	doneAt := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	for out := range results {
		// Discard results for entries evicted or replaced while ProbeOnce was in flight
		// so evicted candidates are never resurrected past detectorMaxNodes.
		st := d.stats[out.addr]
		if st != out.orig {
			continue
		}
		if out.err == nil && out.res != nil && out.res.Status != nil {
			st.lastProbed = doneAt
			st.remain = out.res.RemainConnections
			st.rtt = out.res.RTT
			st.ok = true
			continue
		}
		delete(d.stats, out.addr)
		if normAddr := normalizeDetectAddr(out.addr); normAddr != "" {
			if len(d.bad) >= detectorBadMax {
				for k, exp := range d.bad {
					if !doneAt.Before(exp) {
						delete(d.bad, k)
					}
				}
				if len(d.bad) >= detectorBadMax {
					for k := range d.bad {
						delete(d.bad, k)
						break
					}
				}
			}
			d.bad[normAddr] = doneAt.Add(detectorBadTTL)
		}
	}
}

// ConnectablePeers returns verified reachable addresses with remaining peer
// capacity (RemainConnections > 0), sorted by lowest RTT first.
func (d *NodeDetector) ConnectablePeers(limit int) []string {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	cands := make([]*nodeDetectStat, 0, len(d.stats))
	for _, st := range d.stats {
		if st.ok && st.remain > 0 {
			cp := *st
			cands = append(cands, &cp)
		}
	}
	d.mu.Unlock()

	sort.Slice(cands, func(i, j int) bool {
		if cands[i].remain != cands[j].remain {
			return cands[i].remain > cands[j].remain
		}
		return cands[i].rtt < cands[j].rtt
	})
	if limit > 0 && len(cands) > limit {
		cands = cands[:limit]
	}
	out := make([]string, len(cands))
	for i, st := range cands {
		out[i] = st.addr
	}
	return out
}
