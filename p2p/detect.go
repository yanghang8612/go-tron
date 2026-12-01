package p2p

import (
	"fmt"
	"net"
	"time"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

// defaultStatusProbeTimeout matches libp2p NodeDetectService.NODE_DETECT_TIMEOUT (2s).
const defaultStatusProbeTimeout = 2 * time.Second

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
