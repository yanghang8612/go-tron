package p2p

import (
	"errors"
	"testing"
	"time"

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

	// Dead IP should now be in bad cache, so re-adding should be ignored.
	det.AddCandidates([]string{"10.0.0.4:18888"})
	det.mu.Lock()
	_, readded := det.stats["10.0.0.4:18888"]
	_, isBad := det.bad["10.0.0.4"]
	det.mu.Unlock()
	if readded || !isBad {
		t.Fatalf("expected bad host cached and suppressed (readded=%v isBad=%v)", readded, isBad)
	}
}
