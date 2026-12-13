package discover

import (
	"bytes"
	"fmt"
	"net"
	"path/filepath"
	"sync"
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

// NET-06: Flood 1,200 distinct unbonded MsgPing sources and verify inbound-bond
// pings are bounded (both rate-limited and capped at maxInboundBondPings) so
// outbound bootstrap, pingAll, bucket replacement, and direct sendPingAndTrack
// calls still succeed.
func TestUnbondedInboundPingFloodDoesNotStarveOutboundDiscovery(t *testing.T) {
	localID := bytes.Repeat([]byte{0x01}, NodeIDLen)
	svc, err := NewServiceWithIPv6("127.0.0.1:0", localID, 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Stop()

	// 1. Flood 1,200 distinct unbonded MsgPing sources via handlePacket.
	floodStart := time.Now()
	for i := 0; i < 1200; i++ {
		srcIP := net.IPv4(127, 0, byte((i/250)+1), byte((i%250)+1))
		srcPort := 30000 + (i % 10000)
		senderID := bytes.Repeat([]byte{byte((i % 250) + 2)}, NodeIDLen)
		senderID[0] = byte(i >> 8)
		senderID[1] = byte(i)
		pingPkt, err := EncodeMessage(MsgPing, &corepb.PingMessage{
			From: &corepb.Endpoint{
				NodeId:  senderID,
				Address: []byte(srcIP.String()),
				Port:    int32(srcPort),
			},
			Version:   11111,
			Timestamp: time.Now().UnixMilli(),
		})
		if err != nil {
			t.Fatal(err)
		}
		svc.handlePacket(pingPkt, &net.UDPAddr{IP: srcIP, Port: srcPort})
	}
	floodElapsed := time.Since(floodStart)

	svc.pendingPingsMu.Lock()
	inboundAfterFlood, _ := svc.pendingPingCountsLocked()
	svc.pendingPingsMu.Unlock()
	maxExpected := int(inboundBondGlobalRate) + int(floodElapsed.Seconds()*inboundBondGlobalRate) + 4
	if inboundAfterFlood > maxExpected || inboundAfterFlood >= maxInboundBondPings {
		t.Fatalf("inbound flood rate limiter failed: %d pending inbound pings (maxExpected=%d, elapsed=%v)",
			inboundAfterFlood, maxExpected, floodElapsed)
	}

	// 2. Also saturate the inbound-bond partition directly (simulating sustained flood
	// across multiple seconds) and prove inboundBond caps strictly at maxInboundBondPings (256).
	for i := 0; i < 400; i++ {
		target := &net.UDPAddr{IP: net.IPv4(127, 0, byte((i/200)+20), byte((i%200)+1)), Port: 41000 + i}
		_, _ = svc.sendPingAndTrackOpts(target, endpointFromUDPAddr(target), true, nil)
	}

	svc.pendingPingsMu.Lock()
	inboundCount, outboundCount := svc.pendingPingCountsLocked()
	svc.pendingPingsMu.Unlock()
	if inboundCount != maxInboundBondPings {
		t.Fatalf("inbound pendingPings = %d, want capped at maxInboundBondPings=%d", inboundCount, maxInboundBondPings)
	}
	if outboundCount != 0 {
		t.Fatalf("outbound pendingPings = %d, want 0", outboundCount)
	}

	// 3. Outbound bootstrap, pingAll, direct sendPingAndTrack, and bucket replacement
	// must all still succeed using the dedicated outbound partition.
	bootTarget := "127.0.0.1:42001"
	svc.AddBootstrap([]string{bootTarget})

	tableNode := &Node{
		ID:   bytes.Repeat([]byte{0x80}, NodeIDLen),
		IP:   net.IPv4(127, 0, 0, 1),
		Port: 42002,
	}
	svc.table.Add(tableNode)
	svc.pingAll()

	directTarget := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 42003}
	admitted, err := svc.sendPingAndTrackOpts(directTarget, endpointFromUDPAddr(directTarget), false, nil)
	if err != nil || !admitted {
		t.Fatalf("outbound sendPingAndTrack failed under inbound flood: admitted=%v err=%v", admitted, err)
	}

	// Fill bucket 511 so addOrProbeBucket triggers a replacement probe.
	base := make([]byte, NodeIDLen)
	base[0] = 0x80
	for i := 1; i < BucketSize; i++ {
		id := append([]byte(nil), base...)
		id[63] = byte(i + 1)
		svc.table.Add(&Node{ID: id, IP: net.IPv4(127, 0, 0, 1), Port: 42100 + i})
	}
	candID := append([]byte(nil), base...)
	candID[63] = 0xFE
	svc.addOrProbeBucket(&Node{ID: candID, IP: net.IPv4(127, 0, 0, 1), Port: 42200})

	// Wait briefly for AddBootstrap goroutine to record bootTarget.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		svc.pendingPingsMu.Lock()
		_, hasBoot := svc.pendingPings[bootTarget]
		svc.pendingPingsMu.Unlock()
		if hasBoot {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	svc.pendingPingsMu.Lock()
	_, hasBoot := svc.pendingPings[bootTarget]
	_, hasTable := svc.pendingPings["127.0.0.1:42002"]
	_, hasDirect := svc.pendingPings["127.0.0.1:42003"]
	replCount := len(svc.pendingReplacements)
	svc.pendingPingsMu.Unlock()
	if !hasBoot || !hasTable || !hasDirect || replCount == 0 {
		t.Fatalf("outbound discovery starved under inbound flood: boot=%v table=%v direct=%v repl=%d",
			hasBoot, hasTable, hasDirect, replCount)
	}
}

// NET-07: Concurrent AddBootstrap + Stop stress test and persisted-table Start()
// under -race must never panic on WaitGroup Add/Wait or race on pingOffset.
func TestDiscoverAddBootstrapStopRaceAndPersistedTableStart(t *testing.T) {
	// 1. Repeated concurrent AddBootstrap + Stop stress.
	for round := 0; round < 30; round++ {
		svc, err := NewServiceWithIPv6("127.0.0.1:0", bytes.Repeat([]byte{byte(round + 1)}, NodeIDLen), 11111, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		svc.Start()
		var addrs []string
		for i := 0; i < 16; i++ {
			addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", 45000+i))
		}
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			svc.AddBootstrap(addrs)
		}()
		go func() {
			defer wg.Done()
			svc.AddBootstrap(addrs[8:])
		}()
		go func() {
			defer wg.Done()
			svc.Stop()
		}()
		wg.Wait()
		svc.Stop()
	}

	// 2. Persisted routing table loaded on Start() runs initial pingAll inside maintainLoop
	// with single ownership of pingOffset.
	tablePath := filepath.Join(t.TempDir(), "nodes.json")
	localID := bytes.Repeat([]byte{0x44}, NodeIDLen)
	seedTable := NewTable(localID)
	for i := 0; i < 8; i++ {
		id := bytes.Repeat([]byte{byte(0x50 + i)}, NodeIDLen)
		seedTable.Add(&Node{ID: id, IP: net.IPv4(127, 0, 0, 1), Port: 46000 + i})
	}
	if err := seedTable.Save(tablePath); err != nil {
		t.Fatal(err)
	}

	svc, err := NewServiceWithIPv6("127.0.0.1:0", localID, 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc.SetTablePath(tablePath)
	svc.Start()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		svc.pendingPingsMu.Lock()
		n := len(svc.pendingPings)
		svc.pendingPingsMu.Unlock()
		if n >= 8 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	svc.Stop()
}

// NET-39: Full pendingPings never orphans pendingReplacements, and local UDP
// send failure rolls back pendingPings/pendingReplacements so live incumbents
// are never evicted on timeout.
func TestDiscoverPendingReplacementNoOrphanAndSendErrorRollback(t *testing.T) {
	localID := make([]byte, NodeIDLen)
	svc, err := NewServiceWithIPv6("127.0.0.1:0", localID, 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Stop()

	// Fill bucket 511 to capacity.
	base := make([]byte, NodeIDLen)
	base[0] = 0x80
	for i := 0; i < BucketSize; i++ {
		id := append([]byte(nil), base...)
		id[63] = byte(i + 1)
		svc.table.Add(&Node{ID: id, IP: net.IPv4(127, 0, 0, 1), Port: 47000 + i})
	}

	// Case A: Saturate outbound pendingPings capacity -> addOrProbeBucket must NOT orphan pendingReplacements.
	svc.pendingPingsMu.Lock()
	for i := 0; i < maxOutboundPendingPings; i++ {
		k := fmt.Sprintf("10.1.%d.%d:18888", (i/250)+1, (i%250)+1)
		svc.pendingPings[k] = &pendingPing{
			sentAt: time.Now(),
			ip:     net.IPv4(10, 1, byte((i/250)+1), byte((i%250)+1)),
			port:   18888,
		}
	}
	svc.pendingPingsMu.Unlock()

	candID := append([]byte(nil), base...)
	candID[63] = 0xF1
	svc.addOrProbeBucket(&Node{ID: candID, IP: net.IPv4(127, 0, 0, 1), Port: 47999})

	svc.pendingPingsMu.Lock()
	orphaned := len(svc.pendingReplacements)
	svc.pendingPingsMu.Unlock()
	if orphaned != 0 {
		t.Fatalf("full pendingPings orphaned %d pendingReplacements entries, want 0", orphaned)
	}

	// Case B: Clear pendingPings, close UDP socket to force local SendPing failure,
	// verify both pendingPings and pendingReplacements are rolled back and incumbent stays in table.
	svc.pendingPingsMu.Lock()
	svc.pendingPings = make(map[string]*pendingPing)
	svc.pendingReplacements = make(map[string]*Node)
	svc.pendingPingsMu.Unlock()

	_ = svc.conn.Close()

	incumbent := svc.table.Entries()[0]
	cand2ID := append([]byte(nil), base...)
	cand2ID[63] = 0xF2
	svc.addOrProbeBucket(&Node{ID: cand2ID, IP: net.IPv4(127, 0, 0, 1), Port: 48000})

	// Also test direct sendPingAndTrack rollback on local send error.
	if err := svc.sendPingAndTrack(&net.UDPAddr{IP: incumbent.IP, Port: incumbent.Port}, incumbent.Endpoint()); err == nil {
		t.Fatal("expected local SendPing error on closed UDP conn")
	}

	svc.pendingPingsMu.Lock()
	pingsAfterErr := len(svc.pendingPings)
	replsAfterErr := len(svc.pendingReplacements)
	svc.pendingPingsMu.Unlock()
	if pingsAfterErr != 0 || replsAfterErr != 0 {
		t.Fatalf("local send error left stale entries: pendingPings=%d pendingReplacements=%d", pingsAfterErr, replsAfterErr)
	}
	// Eviction pass must leave all BucketSize incumbents untouched.
	svc.evictTimedOutPings()
	if got := svc.table.Len(); got != BucketSize {
		t.Fatalf("table len after send-error rollback + eviction = %d, want %d", got, BucketSize)
	}
}
