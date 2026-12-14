package discover

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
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
	deadline := time.Now().Add(2 * time.Second)
	var pingCount int
	for time.Now().Before(deadline) {
		svc.pendingPingsMu.Lock()
		pingCount = len(svc.pendingPings)
		svc.pendingPingsMu.Unlock()
		if pingCount >= 8 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if pingCount < 8 {
		t.Fatalf("persisted-table initial pingAll recorded %d pendingPings, want >= 8", pingCount)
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

// NET-39 interleaving: If Ping A inserts pendingPings[key], concurrent Ping B
// (addOrProbeBucket) attaches pendingReplacements[key] and succeeds, and then
// Ping A fails locally, Ping A's rollback MUST NOT delete pendingPings[key] or
// orphan Ping B's replacement probe.
func TestDiscoverOverlappingSendRollbackPreservesConcurrentReplacement(t *testing.T) {
	localID := make([]byte, NodeIDLen)
	svc, err := NewServiceWithIPv6("127.0.0.1:0", localID, 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Stop()

	base := make([]byte, NodeIDLen)
	base[0] = 0x80
	var oldest *Node
	for i := 0; i < BucketSize; i++ {
		id := append([]byte(nil), base...)
		id[63] = byte(i + 1)
		n := &Node{ID: id, IP: net.IPv4(127, 0, 0, 1), Port: 49000 + i}
		if i == 0 {
			oldest = n
		}
		svc.table.Add(n)
	}

	pingAStarted := make(chan struct{})
	releasePingA := make(chan struct{})
	var callNum atomic.Int32
	svc.sendPingFn = func(_ *net.UDPAddr, _, _ *corepb.Endpoint, _ int32) error {
		if callNum.Add(1) == 1 {
			// Ping A: pause until Ping B finishes successfully, then fail locally.
			close(pingAStarted)
			<-releasePingA
			return errors.New("simulated local send error for Ping A")
		}
		// Ping B: succeeds immediately.
		return nil
	}

	pingADone := make(chan error, 1)
	go func() {
		pingADone <- svc.sendPingAndTrack(&net.UDPAddr{IP: oldest.IP, Port: oldest.Port}, oldest.Endpoint())
	}()

	select {
	case <-pingAStarted:
	case <-time.After(time.Second):
		t.Fatal("Ping A never started")
	}

	// While Ping A is in flight, addOrProbeBucket (Ping B) attaches a replacement
	// to the same key and succeeds.
	candID := append([]byte(nil), base...)
	candID[63] = 0xFA
	cand := &Node{ID: candID, IP: net.IPv4(127, 0, 0, 1), Port: 49999}
	svc.addOrProbeBucket(cand)

	// Now let Ping A fail locally.
	close(releasePingA)
	if err := <-pingADone; err == nil {
		t.Fatal("expected Ping A to return simulated local send error")
	}

	key := addrKey(oldest.IP, oldest.Port)
	svc.pendingPingsMu.Lock()
	pp, hasPing := svc.pendingPings[key]
	repl, hasRepl := svc.pendingReplacements[key]
	svc.pendingPingsMu.Unlock()

	if !hasPing || pp == nil || !pp.succeeded || pp.activeSends != 0 {
		t.Fatalf("Ping A rollback broke Ping B pendingPing: has=%v pp=%+v", hasPing, pp)
	}
	if !hasRepl || repl != cand {
		t.Fatalf("replacement missing after Ping A rollback: hasRepl=%v", hasRepl)
	}
}

// NET-39 (Item #4): evictTimedOutPings MUST NOT evict an incumbent or promote a
// provisional replacement while the initial SendPing is still in flight and unconfirmed.
func TestDiscoverEvictTimedOutPingsSkipsInFlightUnconfirmedSend(t *testing.T) {
	localID := make([]byte, NodeIDLen)
	svc, err := NewServiceWithIPv6("127.0.0.1:0", localID, 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Stop()

	base := make([]byte, NodeIDLen)
	base[0] = 0x80
	var oldest *Node
	for i := 0; i < BucketSize; i++ {
		id := append([]byte(nil), base...)
		id[63] = byte(i + 1)
		n := &Node{ID: id, IP: net.IPv4(127, 0, 0, 1), Port: 51000 + i}
		if i == 0 {
			oldest = n
		}
		svc.table.Add(n)
	}

	sendBlocked := make(chan struct{})
	releaseSend := make(chan struct{})
	svc.sendPingFn = func(_ *net.UDPAddr, _, _ *corepb.Endpoint, _ int32) error {
		close(sendBlocked)
		<-releaseSend
		return errors.New("simulated local send error")
	}

	candID := append([]byte(nil), base...)
	candID[63] = 0xFB
	cand := &Node{ID: candID, IP: net.IPv4(127, 0, 0, 1), Port: 51999}

	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		svc.addOrProbeBucket(cand)
	}()

	select {
	case <-sendBlocked:
	case <-time.After(time.Second):
		t.Fatal("addOrProbeBucket never entered sendPingFn")
	}

	// Age the provisional pendingPing past pingTimeout while the initial SendPing is still blocked.
	key := addrKey(oldest.IP, oldest.Port)
	svc.pendingPingsMu.Lock()
	pp := svc.pendingPings[key]
	if pp == nil {
		svc.pendingPingsMu.Unlock()
		t.Fatal("expected provisional pendingPing while SendPing is in flight")
	}
	pp.sentAt = time.Now().Add(-2 * pingTimeout)
	svc.pendingPingsMu.Unlock()

	// Run evictTimedOutPings while SendPing is still unconfirmed: incumbent must survive,
	// provisional replacement must NOT be promoted.
	svc.evictTimedOutPings()

	hasOldest := false
	hasCand := false
	for _, n := range svc.table.Entries() {
		if bytes.Equal(n.ID, oldest.ID) {
			hasOldest = true
		}
		if bytes.Equal(n.ID, cand.ID) {
			hasCand = true
		}
	}
	if !hasOldest || hasCand {
		t.Fatalf("evictTimedOutPings mutated table before SendPing confirmed: hasOldest=%v hasCand=%v", hasOldest, hasCand)
	}

	// Release SendPing to fail locally -> provisional entries roll back cleanly and incumbent stays.
	close(releaseSend)
	select {
	case <-probeDone:
	case <-time.After(time.Second):
		t.Fatal("addOrProbeBucket did not exit after releasing sendPingFn")
	}

	svc.pendingPingsMu.Lock()
	pLen := len(svc.pendingPings)
	rLen := len(svc.pendingReplacements)
	svc.pendingPingsMu.Unlock()
	if pLen != 0 || rLen != 0 {
		t.Fatalf("failed SendPing left stale entries: pendingPings=%d pendingReplacements=%d", pLen, rLen)
	}
}

// NET-39 (P1): A fast Pong arriving concurrently with sendPingAndTrackOpts's
// post-send success bookkeeping must never race on pendingPing.sentAt, and
// sendPingAndTrackOpts must not mutate sentAt after the entry was already
// consumed from s.pendingPings.
func TestDiscoverFastPongConcurrentWithSendPingNoRace(t *testing.T) {
	localID := make([]byte, NodeIDLen)
	localID[0] = 0x11
	svc, err := NewServiceWithIPv6("127.0.0.1:0", localID, 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Stop()

	makePong := func(idByte byte, port int) (*net.UDPAddr, *corepb.Endpoint, []byte) {
		nodeID := make([]byte, NodeIDLen)
		nodeID[0] = 0x42
		nodeID[63] = idByte
		target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}
		ep := &corepb.Endpoint{
			NodeId:  nodeID,
			Address: []byte("127.0.0.1"),
			Port:    int32(port),
		}
		pkt, err := EncodeMessage(MsgPong, &corepb.PongMessage{
			From:      ep,
			Echo:      11111,
			Timestamp: time.Now().UnixMilli(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return target, ep, pkt
	}

	// Sub-check 1 (deterministic): Pong consumes pendingPings[key] while
	// sendPingFn is still executing; when sendPingFn returns nil, the already
	// removed pendingPing entry must NOT have its sentAt overwritten.
	{
		target, ep, pongPkt := makePong(1, 52001)
		key := addrKey(target.IP, target.Port)
		var capturedEntry *pendingPing
		var initialSentAt time.Time

		svc.sendPingFn = func(_ *net.UDPAddr, _, _ *corepb.Endpoint, _ int32) error {
			svc.pendingPingsMu.Lock()
			capturedEntry = svc.pendingPings[key]
			if capturedEntry != nil {
				initialSentAt = capturedEntry.sentAt
			}
			svc.pendingPingsMu.Unlock()
			// Fast Pong arrives and completes while SendPing is still returning.
			svc.handlePacket(pongPkt, target)
			return nil
		}

		if ok, err := svc.sendPingAndTrackOpts(target, ep, false, nil); !ok || err != nil {
			t.Fatalf("sendPingAndTrackOpts failed: ok=%v err=%v", ok, err)
		}
		if capturedEntry == nil {
			t.Fatal("expected provisional pendingPing entry during sendPingFn")
		}
		svc.pendingPingsMu.Lock()
		gotSentAt := capturedEntry.sentAt
		stillPresent := svc.pendingPings[key] != nil
		svc.pendingPingsMu.Unlock()
		if stillPresent {
			t.Fatal("pendingPing should remain deleted after fast Pong")
		}
		if !gotSentAt.Equal(initialSentAt) {
			t.Fatalf("consumed pendingPing.sentAt mutated after Pong: got %v, want %v", gotSentAt, initialSentAt)
		}
	}

	// Sub-check 2 (-race stress): Spawn handlePacket(Pong) concurrently right
	// as sendPingFn returns nil across 64 rounds so both sides race directly on
	// pendingPingsMu and RTT computation.
	for i := 0; i < 64; i++ {
		target, ep, pongPkt := makePong(byte(i+2), 52100+i)
		pongDone := make(chan struct{})
		pongStarted := make(chan struct{})
		var fireOnce sync.Once
		svc.sendPingFn = func(dst *net.UDPAddr, _, _ *corepb.Endpoint, _ int32) error {
			if dst != nil && dst.Port == target.Port {
				fireOnce.Do(func() {
					go func() {
						defer close(pongDone)
						close(pongStarted)
						svc.handlePacket(pongPkt, target)
					}()
					<-pongStarted
				})
			}
			return nil
		}
		if ok, err := svc.sendPingAndTrackOpts(target, ep, false, nil); !ok || err != nil {
			t.Fatalf("round %d: sendPingAndTrackOpts failed: ok=%v err=%v", i, ok, err)
		}
		<-pongDone
		if !svc.isBonded(target.IP, target.Port) {
			t.Fatalf("round %d: expected peer to be bonded after concurrent fast Pong", i)
		}
	}
}

// NET-06: Verify out-of-order timestamps never move lastTick backwards and
// random-IP floods under global saturation do not touch or prune perIP.
func TestDiscoverInboundRateLimiterOutOfOrderAndGlobalSaturation(t *testing.T) {
	svc, err := NewServiceWithIPv6("127.0.0.1:0", bytes.Repeat([]byte{0x77}, NodeIDLen), 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Stop()

	t0 := time.Now()
	ip := net.IPv4(198, 51, 100, 10)
	// Drain per-IP bond burst (4 tokens) at t0.
	for i := 0; i < int(inboundBondPerIPBurst); i++ {
		if !svc.allowInboundLimitAt(ip, t0, false) {
			t.Fatalf("burst %d at t0 should succeed", i+1)
		}
	}
	if svc.allowInboundLimitAt(ip, t0, false) {
		t.Fatal("5th token at t0 should be throttled")
	}

	// Out-of-order earlier timestamp (t0 - 10s) must NOT rewind lastTick or refill.
	if svc.allowInboundLimitAt(ip, t0.Add(-10*time.Second), false) {
		t.Fatal("earlier timestamp must not allow")
	}
	// Advance only 100ms after t0 (0.2 tokens at 2/s -> still < 1.0); if lastTick
	// had rewound to t0-10s this would have falsely refilled full burst.
	if svc.allowInboundLimitAt(ip, t0.Add(100*time.Millisecond), false) {
		t.Fatal("out-of-order timestamp caused false double-refill")
	}
	// Advance 600ms after t0 (1.2 tokens at 2/s) -> 1 token available.
	if !svc.allowInboundLimitAt(ip, t0.Add(600*time.Millisecond), false) {
		t.Fatal("expected 1 token after 600ms @ 2/s")
	}

	// Pre-fill perIP to maxInboundPingIPLimiters and exhaust global tokens.
	tFlood := t0.Add(5 * time.Second)
	svc.inboundLimitMu.Lock()
	svc.inboundBondGlobal = pingRateBucket{tokens: 0, lastTick: tFlood}
	svc.inboundBondPerIP = make(map[string]*pingRateBucket, maxInboundPingIPLimiters)
	for i := 0; i < maxInboundPingIPLimiters; i++ {
		k := fmt.Sprintf("10.9.%d.%d", i/250, i%250)
		svc.inboundBondPerIP[k] = &pingRateBucket{tokens: 1, lastTick: tFlood}
	}
	svc.inboundLimitMu.Unlock()

	// Flood 500 brand-new random IPs while global tokens == 0: must reject in O(1)
	// without inserting any new IP or evicting existing perIP entries.
	for i := 0; i < 500; i++ {
		attackerIP := net.IPv4(203, 0, byte(i/250), byte(i%250))
		if svc.allowInboundLimitAt(attackerIP, tFlood, false) {
			t.Fatalf("random IP %s allowed while global tokens exhausted", attackerIP)
		}
	}
	svc.inboundLimitMu.Lock()
	_, insertedAttacker := svc.inboundBondPerIP["203.0.0.0"]
	_, keptSentinel := svc.inboundBondPerIP["10.9.0.0"]
	mapLen := len(svc.inboundBondPerIP)
	svc.inboundLimitMu.Unlock()
	if insertedAttacker || !keptSentinel || mapLen != maxInboundPingIPLimiters {
		t.Fatalf("global flood mutated perIP: inserted=%v keptSentinel=%v len=%d",
			insertedAttacker, keptSentinel, mapLen)
	}
}

// Wire parity: UDP discovery enforces exclusive < MaxDiscoveryPacketSize (2048)
// in DecodeMessage and in readLoop before worker admission.
func TestDiscoverPacketSizeBoundary2047Vs2048(t *testing.T) {
	// 1. DecodeMessage boundary: 2047 accepted, 2048 rejected.
	okPkt := make([]byte, MaxDiscoveryPacketSize-1)
	okPkt[0] = MsgPing
	if msgType, payload, err := DecodeMessage(okPkt); err != nil || msgType != MsgPing || len(payload) != MaxDiscoveryPacketSize-2 {
		t.Fatalf("DecodeMessage(2047) = (%#x, len=%d, err=%v), want ok", msgType, len(payload), err)
	}
	tooBigPkt := make([]byte, MaxDiscoveryPacketSize)
	tooBigPkt[0] = MsgPing
	if _, _, err := DecodeMessage(tooBigPkt); err == nil {
		t.Fatal("DecodeMessage(2048) must reject packet >= MaxDiscoveryPacketSize")
	}

	// 2. Live UDP readLoop boundary: 2048-byte Ping is dropped, 2047-byte Ping gets Pong.
	svc, err := NewServiceWithIPv6("127.0.0.1:0", bytes.Repeat([]byte{0x88}, NodeIDLen), 11111, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc.Start()
	defer svc.Stop()

	client, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	clientPort := client.LocalAddr().(*net.UDPAddr).Port
	svcUDP := svc.LocalAddr().(*net.UDPAddr)

	basePing, err := EncodeMessage(MsgPing, &corepb.PingMessage{
		From: &corepb.Endpoint{
			NodeId:  bytes.Repeat([]byte{0x99}, NodeIDLen),
			Address: []byte("127.0.0.1"),
			Port:    int32(clientPort),
		},
		Version:   11111,
		Timestamp: time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Pad using valid unknown protobuf field 100 (length-delimited bytes) to hit exact lengths.
	padTo := func(base []byte, targetLen int) []byte {
		out := append([]byte(nil), base...)
		// Tag for field 100, wire type 2: (100<<3)|2 = 802 = varint [0xa2, 0x06] (2 bytes).
		// Length varint for ~1900 bytes takes 2 bytes -> 4 bytes overhead.
		padBodyLen := targetLen - len(out) - 4
		if padBodyLen < 128 {
			t.Fatalf("unexpected padBodyLen=%d", padBodyLen)
		}
		out = append(out, 0xa2, 0x06, byte((padBodyLen&0x7f)|0x80), byte(padBodyLen>>7))
		out = append(out, make([]byte, padBodyLen)...)
		if len(out) != targetLen {
			t.Fatalf("padded len=%d, want %d", len(out), targetLen)
		}
		return out
	}

	// Send 2048-byte packet -> must be dropped (no Pong).
	if _, err := client.WriteToUDP(padTo(basePing, MaxDiscoveryPacketSize), svcUDP); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4096)
	_ = client.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	if n, _, err := client.ReadFromUDP(buf); err == nil {
		t.Fatalf("expected 2048-byte Ping to be dropped, received %d-byte reply", n)
	}

	// Send 2047-byte packet -> must be accepted and answered with Pong.
	if _, err := client.WriteToUDP(padTo(basePing, MaxDiscoveryPacketSize-1), svcUDP); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	n, _, err := client.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("expected Pong reply for 2047-byte Ping: %v", err)
	}
	if typ, _, err := DecodeMessage(buf[:n]); err != nil || (typ != MsgPong && typ != MsgPing) {
		t.Fatalf("unexpected reply to 2047-byte Ping: type=%#x err=%v", typ, err)
	}
}
