package p2p

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net"
	"testing"
	"time"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
)

func TestNodeDetectorRanksConnectablePeersAndCachesBad(t *testing.T) {
	det := NewNodeDetector(func(addr string) (*StatusProbeResult, error) {
		switch addr {
		case "10.0.0.1:18888":
			return &StatusProbeResult{
				Status:            &p2ppb.StatusMessage{MaxConnections: 30, CurrentConnections: 10},
				RTT:               45 * time.Millisecond,
				RemainConnections: 20,
			}, nil
		case "10.0.0.2:18888":
			return &StatusProbeResult{
				Status:            &p2ppb.StatusMessage{MaxConnections: 30, CurrentConnections: 2},
				RTT:               10 * time.Millisecond,
				RemainConnections: 28,
			}, nil
		case "10.0.0.3:18888":
			return &StatusProbeResult{
				Status:            &p2ppb.StatusMessage{MaxConnections: 30, CurrentConnections: 30},
				RTT:               5 * time.Millisecond,
				RemainConnections: 0,
			}, nil
		default:
			return nil, errors.New("dial timeout")
		}
	})

	det.AddCandidates([]string{
		"10.0.0.1:18888",
		"10.0.0.2:18888",
		"10.0.0.3:18888",
		"10.0.0.4:18888",
		"invalid-addr",
	})
	det.ProbeOnce(time.Now(), 10)

	got := det.ConnectablePeers(10)
	if len(got) != 2 || got[0] != "10.0.0.2:18888" || got[1] != "10.0.0.1:18888" {
		t.Fatalf("ConnectablePeers = %v, want [10.0.0.2:18888 10.0.0.1:18888]", got)
	}

	// Dead endpoint should now be in bad cache keyed by ip:port, so re-adding it is ignored,
	// while a different port on the same IP remains probeable.
	det.AddCandidates([]string{"10.0.0.4:18888", "10.0.0.4:18889"})
	det.mu.Lock()
	_, readded := det.stats["10.0.0.4:18888"]
	_, diffPortAdded := det.stats["10.0.0.4:18889"]
	_, isBad := det.bad["10.0.0.4:18888"]
	det.mu.Unlock()
	if readded || !isBad || !diffPortAdded {
		t.Fatalf("expected per-addr bad quarantine (readded=%v isBad=%v diffPortAdded=%v)", readded, isBad, diffPortAdded)
	}
}

func TestProbeStatusNetworkMismatchAndInt32Clamp(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	respondWith := make(chan *p2ppb.StatusMessage, 2)
	go func() {
		for resp := range respondWith {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_, _, _ = ReadMsgLimit(conn, MaxHandshakeMessageSize)
			payload, _ := EncodeStatus(resp)
			_ = WriteMsg(conn, MsgLibp2pStatus, payload)
			_ = conn.Close()
		}
	}()
	defer close(respondWith)

	validFrom := &corepb.Endpoint{
		Address: []byte("127.0.0.1"),
		Port:    18888,
		NodeId:  bytes.Repeat([]byte{0x01}, 64),
	}

	// 1. NetworkId mismatch must be rejected.
	respondWith <- &p2ppb.StatusMessage{From: validFrom, NetworkId: 2019, MaxConnections: 50, CurrentConnections: 10}
	if _, err := ProbeStatus(ln.Addr().String(), nil, 11111, 11111, 30, 0, time.Second); err == nil {
		t.Fatal("expected ProbeStatus to reject mismatched NetworkId")
	}

	// 2. Missing From endpoint must be rejected (libp2p 2.3.0 / ValidateStatus).
	respondWith <- &p2ppb.StatusMessage{NetworkId: 11111, MaxConnections: 50, CurrentConnections: 10}
	if _, err := ProbeStatus(ln.Addr().String(), nil, 11111, 11111, 30, 0, time.Second); err == nil {
		t.Fatal("expected ProbeStatus to reject missing From endpoint")
	}

	// 3. int32 subtraction overflow (MaxConnections - (-MinInt32)) must clamp to math.MaxInt32.
	respondWith <- &p2ppb.StatusMessage{From: validFrom, NetworkId: 11111, MaxConnections: 100, CurrentConnections: math.MinInt32}
	res, err := ProbeStatus(ln.Addr().String(), nil, 11111, 11111, 30, 0, time.Second)
	if err != nil {
		t.Fatalf("ProbeStatus clamp test failed: %v", err)
	}
	if res.RemainConnections != math.MaxInt32 {
		t.Fatalf("RemainConnections = %d, want math.MaxInt32 (%d)", res.RemainConnections, math.MaxInt32)
	}
}

func TestNodeDetectorEvictsFullNodesInsteadOfStarving(t *testing.T) {
	det := NewNodeDetector(func(addr string) (*StatusProbeResult, error) {
		return &StatusProbeResult{
			Status:            &p2ppb.StatusMessage{MaxConnections: 30, CurrentConnections: 30},
			RemainConnections: 0,
		}, nil
	})

	fullAddrs := make([]string, 0, detectorMaxNodes)
	now := time.Now().Add(-time.Minute)
	det.mu.Lock()
	for i := 0; i < detectorMaxNodes; i++ {
		addr := fmt.Sprintf("198.51.%d.%d:18888", (i/250)+1, (i%250)+1)
		det.stats[addr] = &nodeDetectStat{
			addr:       addr,
			lastProbed: now.Add(time.Duration(i) * time.Millisecond),
			ok:         true,
			remain:     0,
		}
		fullAddrs = append(fullAddrs, addr)
	}
	det.mu.Unlock()

	det.AddCandidates([]string{"203.0.113.55:18888"})
	det.mu.Lock()
	_, added := det.stats["203.0.113.55:18888"]
	_, oldestEvicted := det.stats[fullAddrs[0]]
	total := len(det.stats)
	det.mu.Unlock()
	if !added || oldestEvicted || total != detectorMaxNodes {
		t.Fatalf("expected full-node eviction: added=%v oldestEvicted=%v total=%d", added, oldestEvicted, total)
	}
}
