package discover

import (
	"bytes"
	"net"
	"testing"
	"time"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestNeighboursTrimmedBelowMaxDiscoveryPacketSize(t *testing.T) {
	receiver, err := NewConnWithIPv6("127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	sender, err := NewConnWithIPv6("127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	// Build 40 endpoints with 64B IDs + IPv4 + IPv6 (> 3 KB total) to verify
	// outgoing Neighbours packets are trimmed below MaxDiscoveryPacketSize (2048).
	eps := make([]*corepb.Endpoint, 40)
	for i := range eps {
		eps[i] = &corepb.Endpoint{
			NodeId:      bytes.Repeat([]byte{byte(i + 1)}, 64),
			Address:     []byte("198.51.100.1"),
			AddressIpv6: []byte("2001:db8:abcd:1234::1"),
			Port:        int32(18888 + i),
		}
	}
	fromEP := &corepb.Endpoint{
		Address: []byte("127.0.0.1"),
		Port:    18888,
		NodeId:  bytes.Repeat([]byte{0x99}, 64),
	}

	toAddr := receiver.LocalAddr().(*net.UDPAddr)
	if err := sender.SendNeighboursWithTimestamp(toAddr, fromEP, eps, time.Now().UnixMilli()); err != nil {
		t.Fatalf("SendNeighboursWithTimestamp: %v", err)
	}

	buf := make([]byte, 4096)
	_ = receiver.conn.SetReadDeadline(time.Now().Add(time.Second))
	n, _, err := receiver.ReadFrom(buf)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if n >= MaxDiscoveryPacketSize {
		t.Fatalf("neighbours packet length = %d, want < %d", n, MaxDiscoveryPacketSize)
	}
	var msg corepb.Neighbours
	if err := proto.Unmarshal(buf[1:n], &msg); err != nil {
		t.Fatalf("Unmarshal Neighbours: %v", err)
	}
	if len(msg.Neighbours) == 0 || len(msg.Neighbours) >= len(eps) {
		t.Fatalf("expected trimmed neighbour list (0 < n < %d), got %d", len(eps), len(msg.Neighbours))
	}
}

func TestSendPingAndTrackPreservesInitialTimestamp(t *testing.T) {
	svc, err := NewServiceWithIPv6("127.0.0.1:0", bytes.Repeat([]byte{0x11}, 64), 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.conn.Close()

	target := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 19999}
	toEP := &corepb.Endpoint{Address: []byte("127.0.0.1"), Port: 19999}
	if err := svc.sendPingAndTrack(target, toEP); err != nil {
		t.Fatalf("first sendPingAndTrack: %v", err)
	}
	key := addrKey(target.IP, target.Port)
	svc.pendingPingsMu.Lock()
	firstSent := svc.pendingPings[key].sentAt
	svc.pendingPingsMu.Unlock()

	time.Sleep(15 * time.Millisecond)
	if err := svc.sendPingAndTrack(target, toEP); err != nil {
		t.Fatalf("second sendPingAndTrack: %v", err)
	}
	svc.pendingPingsMu.Lock()
	secondSent := svc.pendingPings[key].sentAt
	svc.pendingPingsMu.Unlock()

	if !secondSent.Equal(firstSent) {
		t.Fatalf("sendPingAndTrack overwrote sentAt: first=%v second=%v", firstSent, secondSent)
	}
}

func TestHandlePacketRejectsInvalidEndpointBeforeSenderOverride(t *testing.T) {
	svc, err := NewServiceWithIPv6("127.0.0.1:0", bytes.Repeat([]byte{0x22}, 64), 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.conn.Close()

	// Send Ping with invalid From.Address (non-IP garbage) from a valid UDP socket;
	// ValidEndpoint must reject BEFORE applySenderAddr overwrites IP/Port.
	badPing := &corepb.PingMessage{
		From: &corepb.Endpoint{
			Address: []byte("not-an-ip"),
			Port:    18888,
			NodeId:  bytes.Repeat([]byte{0x07}, 64),
		},
		Version:   11111,
		Timestamp: time.Now().UnixMilli(),
	}
	raw, err := proto.Marshal(badPing)
	if err != nil {
		t.Fatal(err)
	}
	pkt := append([]byte{MsgPing}, raw...)
	svc.handlePacket(pkt, &net.UDPAddr{IP: net.ParseIP("198.51.100.7"), Port: 18888})

	svc.pendingPingsMu.Lock()
	defer svc.pendingPingsMu.Unlock()
	if len(svc.pendingPings) != 0 {
		t.Fatalf("expected invalid Ping.From to be rejected before reverse ping, got %d pendingPings", len(svc.pendingPings))
	}
}
