package p2p

import (
	"net"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/p2p/discover"
	discoverpb "github.com/tronprotocol/go-tron/proto/core"
)

func TestTrafficStatsRecordTCPAndUDP(t *testing.T) {
	beforeTCP, beforeUDP := TrafficStatsSnapshot()

	// Exercise TCP counters via a pair of Peers over net.Pipe.
	c1, c2 := net.Pipe()
	h1 := &testHandler{}
	h2 := &testHandler{}
	p1 := NewPeer(c1, "traffic:1", false, h1)
	p2 := NewPeer(c2, "traffic:2", true, h2)
	p1.Start()
	p2.Start()
	defer p1.Stop()
	defer p2.Stop()

	payload := []byte("hello-traffic")
	p1.Send(MsgPing, payload)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		h2.mu.Lock()
		n := len(h2.messages)
		h2.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Exercise UDP counters via local loopback discover Conns.
	u1, err := discover.NewConn("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewConn 1: %v", err)
	}
	defer u1.Close()
	u2, err := discover.NewConn("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewConn 2: %v", err)
	}
	defer u2.Close()

	ep1 := &discoverpb.Endpoint{NodeId: discover.GenerateNodeID(), Address: []byte("127.0.0.1"), Port: 18888}
	ep2 := &discoverpb.Endpoint{NodeId: discover.GenerateNodeID(), Address: []byte("127.0.0.1"), Port: 18889}
	target := u2.LocalAddr().(*net.UDPAddr)
	if err := u1.SendPing(target, ep1, ep2, 201910292); err != nil {
		t.Fatalf("SendPing: %v", err)
	}
	buf := make([]byte, 2048)
	if _, _, err := u2.ReadFrom(buf); err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}

	afterTCP, afterUDP := TrafficStatsSnapshot()
	if afterTCP.OutPackets <= beforeTCP.OutPackets || afterTCP.OutBytes <= beforeTCP.OutBytes {
		t.Fatalf("expected TCP outbound counters to grow: before=%+v after=%+v", beforeTCP, afterTCP)
	}
	if afterTCP.InPackets <= beforeTCP.InPackets || afterTCP.InBytes <= beforeTCP.InBytes {
		t.Fatalf("expected TCP inbound counters to grow: before=%+v after=%+v", beforeTCP, afterTCP)
	}
	if afterUDP.OutPackets <= beforeUDP.OutPackets || afterUDP.OutBytes <= beforeUDP.OutBytes {
		t.Fatalf("expected UDP outbound counters to grow: before=%+v after=%+v", beforeUDP, afterUDP)
	}
	if afterUDP.InPackets <= beforeUDP.InPackets || afterUDP.InBytes <= beforeUDP.InBytes {
		t.Fatalf("expected UDP inbound counters to grow: before=%+v after=%+v", beforeUDP, afterUDP)
	}
}
