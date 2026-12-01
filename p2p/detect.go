package p2p

import (
	"fmt"
	"net"
	"sort"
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
// against addr and closes the socket immediately afterward.
func ProbeStatus(
	addr string,
	localEP *corepb.Endpoint,
	networkID, version, maxConn, curConn int32,
	timeout time.Duration,
) (*StatusProbeResult, error) {
	if timeout <= 0 {
		timeout = defaultStatusProbeTimeout
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	req := BuildStatusMessageWithVersion(localEP, networkID, version, maxConn, curConn)
	payload, err := EncodeStatus(req)
	if err != nil {
		return nil, fmt.Errorf("encode status: %w", err)
	}
	start := time.Now()
	if err := WriteMsg(conn, MsgLibp2pStatus, payload); err != nil {
		return nil, fmt.Errorf("send status: %w", err)
	}
	code, respPayload, err := ReadMsg(conn)
	if err != nil {
		return nil, fmt.Errorf("read status: %w", err)
	}
	if code != MsgLibp2pStatus {
		return nil, fmt.Errorf("expected STATUS (0x%02x), got 0x%02x", MsgLibp2pStatus, code)
	}
	resp, err := ParseStatus(respPayload)
	if err != nil {
		return nil, err
	}
	remain := resp.MaxConnections - resp.CurrentConnections
	if remain < 0 {
		remain = 0
	}
	return &StatusProbeResult{
		Status:            resp,
		RTT:               time.Since(start),
		RemainConnections: remain,
	}, nil
}

// ProbePeerStatus queries a remote endpoint's libp2p STATUS (0xFC) using this
// server's local identity, network ID, version, and current connection counts.
func (s *Server) ProbePeerStatus(addr string, timeout time.Duration) (*StatusProbeResult, error) {
	if s == nil {
		return nil, fmt.Errorf("nil p2p server")
	}
	return ProbeStatus(
		addr,
		s.LocalEndpoint(),
		s.config.NetworkID,
		s.config.Version,
		int32(s.config.MaxPeers),
		int32(s.PeerCount()),
		timeout,
	)
}

type nodeDetectStat struct {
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
	probe    func(addr string) (*StatusProbeResult, error)
	interval time.Duration

	mu       sync.Mutex
	stats    map[string]*nodeDetectStat
	bad      map[string]time.Time
	quit     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewNodeDetector constructs a background detector using probe to query remote
// endpoints.
func NewNodeDetector(probe func(addr string) (*StatusProbeResult, error)) *NodeDetector {
	return &NodeDetector{
		probe:    probe,
		interval: detectorCycleDefault,
		stats:    make(map[string]*nodeDetectStat),
		bad:      make(map[string]time.Time),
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
	d.stopOnce.Do(func() { close(d.quit) })
	d.wg.Wait()
}

// AddCandidates queues candidate host:port addresses for probing unless they are
// already tracked or currently quarantined in the bad-node cache.
func (d *NodeDetector) AddCandidates(addrs []string) {
	if d == nil || len(addrs) == 0 {
		return
	}
	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, addr := range addrs {
		if !validCachedPeerAddress(addr) {
			continue
		}
		if _, exists := d.stats[addr]; exists {
			continue
		}
		if len(d.stats) >= detectorMaxNodes {
			break
		}
		host := normalizeHost(addr)
		if host != "" {
			if exp, isBad := d.bad[host]; isBad {
				if now.Before(exp) {
					continue
				}
				delete(d.bad, host)
			}
		}
		d.stats[addr] = &nodeDetectStat{addr: addr}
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
	addrs := make([]string, len(due))
	for i, st := range due {
		addrs[i] = st.addr
		st.lastProbed = now
	}
	d.mu.Unlock()

	if len(addrs) == 0 {
		return
	}

	type outcome struct {
		addr string
		res  *StatusProbeResult
		err  error
	}
	results := make(chan outcome, len(addrs))
	var wg sync.WaitGroup
	for _, addr := range addrs {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			res, err := d.probe(target)
			results <- outcome{addr: target, res: res, err: err}
		}(addr)
	}
	wg.Wait()
	close(results)

	doneAt := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	for out := range results {
		if out.err == nil && out.res != nil && out.res.Status != nil {
			st := d.stats[out.addr]
			if st == nil {
				st = &nodeDetectStat{addr: out.addr}
				d.stats[out.addr] = st
			}
			st.lastProbed = doneAt
			st.remain = out.res.RemainConnections
			st.rtt = out.res.RTT
			st.ok = true
			continue
		}
		delete(d.stats, out.addr)
		if host := normalizeHost(out.addr); host != "" {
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
			d.bad[host] = doneAt.Add(detectorBadTTL)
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
		if cands[i].rtt != cands[j].rtt {
			return cands[i].rtt < cands[j].rtt
		}
		return cands[i].remain > cands[j].remain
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
