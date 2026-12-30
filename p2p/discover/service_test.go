package discover

import (
	"bytes"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	discoverpb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// TestPingTimeoutEjectsFromTable verifies that when evictTimedOutPings runs,
// nodes whose pings have exceeded pingTimeout are removed from the routing table.
func TestPingTimeoutEjectsFromTable(t *testing.T) {
	localID := bytes.Repeat([]byte{0x00}, 64)
	table := NewTable(localID)

	ip := net.IPv4(10, 0, 0, 1)
	port := 18888
	nodeID := bytes.Repeat([]byte{0xFF}, 64)
	table.Add(&Node{ID: nodeID, IP: ip, Port: port})
	if table.Len() != 1 {
		t.Fatalf("expected 1 node, got %d", table.Len())
	}

	svc := &Service{
		table:        table,
		pendingPings: make(map[string]*pendingPing),
	}

	// Record a pending ping that is already past the timeout
	key := "10.0.0.1:18888"
	svc.pendingPings[key] = &pendingPing{
		sentAt: time.Now().Add(-(pingTimeout + time.Second)),
		ip:     ip,
		port:   port,
	}

	svc.evictTimedOutPings()

	// Node must have been removed from the table
	if table.Len() != 0 {
		t.Fatalf("expected table empty after ping timeout eviction, got %d nodes", table.Len())
	}
	// Pending ping must have been cleared
	if len(svc.pendingPings) != 0 {
		t.Fatal("expected pendingPings empty after eviction")
	}
}

// TestNextLookupTargetRotation verifies that every kademliaMaxLoop-th cycle uses
// the local node ID as the lookup target (self-health) and all other cycles use
// a random target. Over 20 iterations exactly 4 self-hits are expected
// (cycles 5, 10, 15, 20).
func TestNextLookupTargetRotation(t *testing.T) {
	svc := &Service{table: &Table{localID: bytes.Repeat([]byte{0xAA}, 64)}}
	selfHits := 0
	for i := 0; i < 20; i++ {
		target := svc.nextLookupTarget()
		if bytes.Equal(target, svc.table.localID) {
			selfHits++
		}
	}
	// Over 20 iterations, self should be hit every 5th time = 4 times.
	if selfHits != 4 {
		t.Fatalf("self-lookup count = %d, want 4", selfHits)
	}
}

func TestValidNodeAndEndpointToNodeNil(t *testing.T) {
	if EndpointToNode(nil) != nil {
		t.Fatal("EndpointToNode(nil) should return nil")
	}
	if ValidNode(nil) {
		t.Fatal("ValidNode(nil) must be false")
	}
	validID := bytes.Repeat([]byte{0x11}, NodeIDLen)
	if !ValidNode(&Node{ID: validID, IP: net.IPv4(1, 2, 3, 4), Port: 18888}) {
		t.Fatal("expected valid IPv4 node to pass")
	}
	if ValidNode(&Node{ID: []byte{1, 2}, IP: net.IPv4(1, 2, 3, 4), Port: 18888}) {
		t.Fatal("short NodeID must fail ValidNode")
	}
	if ValidNode(&Node{ID: validID, IP: net.IPv4zero, Port: 18888}) {
		t.Fatal("0.0.0.0 must fail ValidNode")
	}
	if ValidNode(&Node{ID: validID, IP: net.IPv4(1, 2, 3, 4), Port: 0}) {
		t.Fatal("port 0 must fail ValidNode")
	}
	if ValidNode(&Node{ID: validID, IP: net.IPv4(1, 2, 3, 4), Port: 70000}) {
		t.Fatal("port > 65535 must fail ValidNode")
	}
}

func TestHandlePacketSafetyAndProtocolChecks(t *testing.T) {
	localID := bytes.Repeat([]byte{0x01}, NodeIDLen)
	peerID := bytes.Repeat([]byte{0x02}, NodeIDLen)
	svc, err := NewService("127.0.0.1:0", localID, 11111, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.conn.Close()

	// NewService replaces unspecified/localhost safely and never advertises 0.0.0.0.
	if got := string(svc.localEP.Address); got != "127.0.0.1" {
		t.Fatalf("localEP.Address = %q, want 127.0.0.1", got)
	}

	var discovered atomic.Int32
	svc.SetOnNewPeer(func(string) { discovered.Add(1) })
	from := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 19999}

	// 1) Nil From on all packet types must not panic or pollute state.
	for _, tc := range []struct {
		code byte
		msg  proto.Message
	}{
		{MsgPing, &discoverpb.PingMessage{Version: 11111}},
		{MsgPong, &discoverpb.PongMessage{Echo: 11111}},
		{MsgFindNode, &discoverpb.FindNeighbours{TargetId: peerID}},
		{MsgNeighbours, &discoverpb.Neighbours{}},
	} {
		pkt, err := EncodeMessage(tc.code, tc.msg)
		if err != nil {
			t.Fatal(err)
		}
		svc.handlePacket(pkt, from)
	}
	if svc.table.Len() != 0 || discovered.Load() != 0 {
		t.Fatalf("nil-From packets modified table=%d discovered=%d", svc.table.Len(), discovered.Load())
	}

	// 2) Wrong networkID Ping is ignored.
	badPing, _ := EncodeMessage(MsgPing, &discoverpb.PingMessage{
		From:    &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: 19999},
		Version: 99999,
	})
	svc.handlePacket(badPing, from)
	if svc.table.Len() != 0 {
		t.Fatalf("wrong networkID Ping added node to table")
	}

	// 3) Unsolicited Pong is dropped (neither table nor onNewPeer).
	unsolicitedPong, _ := EncodeMessage(MsgPong, &discoverpb.PongMessage{
		From: &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: 19999},
		Echo: 11111,
	})
	svc.handlePacket(unsolicitedPong, from)
	if svc.table.Len() != 0 || discovered.Load() != 0 {
		t.Fatalf("unsolicited Pong modified table=%d discovered=%d", svc.table.Len(), discovered.Load())
	}

	// 4) Wrong-echo Pong even when solicited is dropped.
	key := addrKey(from.IP, from.Port)
	svc.pendingPingsMu.Lock()
	svc.pendingPings[key] = &pendingPing{sentAt: time.Now(), ip: from.IP, port: from.Port}
	svc.pendingPingsMu.Unlock()
	badEchoPong, _ := EncodeMessage(MsgPong, &discoverpb.PongMessage{
		From: &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: 19999},
		Echo: 22222,
	})
	svc.handlePacket(badEchoPong, from)
	if svc.table.Len() != 0 || discovered.Load() != 0 {
		t.Fatalf("wrong-Echo Pong modified table=%d discovered=%d", svc.table.Len(), discovered.Load())
	}

	// 5) Solicited Pong with matching Echo succeeds.
	svc.handlePacket(unsolicitedPong, from)
	if svc.table.Len() != 1 || discovered.Load() != 1 {
		t.Fatalf("solicited Pong expected table=1 discovered=1, got table=%d discovered=%d", svc.table.Len(), discovered.Load())
	}

	// 6) Solicited Neighbours pings valid neighbour WITHOUT adding it directly to table.
	peerConn, err := NewConn("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peerConn.Close()
	peerUDP := peerConn.conn.LocalAddr().(*net.UDPAddr)
	neighbourID := bytes.Repeat([]byte{0x03}, NodeIDLen)
	svc.recordPendingFindNode(from.IP, from.Port)
	nbPkt, _ := EncodeMessage(MsgNeighbours, &discoverpb.Neighbours{
		From: &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: 19999},
		Neighbours: []*discoverpb.Endpoint{
			{NodeId: neighbourID, Address: []byte("127.0.0.1"), Port: int32(peerUDP.Port)},
		},
	})
	svc.handlePacket(nbPkt, from)

	buf := make([]byte, maxUDPPacket)
	_ = peerConn.conn.SetReadDeadline(time.Now().Add(time.Second))
	n, _, err := peerConn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("expected Ping to neighbour returned in Neighbours: %v", err)
	}
	msgType, _, err := DecodeMessage(buf[:n])
	if err != nil || msgType != MsgPing {
		t.Fatalf("expected MsgPing, got %#x err=%v", msgType, err)
	}
	if svc.table.Len() != 1 {
		t.Fatalf("Neighbours should not add unverified node before Pong; table len=%d", svc.table.Len())
	}
}

func TestHandlePingRepliesWithServiceNetworkID(t *testing.T) {
	localID := bytes.Repeat([]byte{0x01}, NodeIDLen)
	peerID := bytes.Repeat([]byte{0x02}, NodeIDLen)
	svc, err := NewService("127.0.0.1:0", localID, 11111, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.conn.Close()

	peerConn, err := NewConn("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peerConn.Close()
	peerUDP := peerConn.conn.LocalAddr().(*net.UDPAddr)

	pingPkt, _ := EncodeMessage(MsgPing, &discoverpb.PingMessage{
		From:    &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: int32(peerUDP.Port)},
		Version: 11111,
	})
	svc.handlePacket(pingPkt, peerUDP)

	buf := make([]byte, maxUDPPacket)
	_ = peerConn.conn.SetReadDeadline(time.Now().Add(time.Second))
	n, _, err := peerConn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("read pong: %v", err)
	}
	msgType, payload, err := DecodeMessage(buf[:n])
	if err != nil || msgType != MsgPong {
		t.Fatalf("expected MsgPong, got %#x err=%v", msgType, err)
	}
	var pong discoverpb.PongMessage
	if err := proto.Unmarshal(payload, &pong); err != nil {
		t.Fatal(err)
	}
	if pong.Echo != 11111 {
		t.Fatalf("pong.Echo = %d, want 11111", pong.Echo)
	}
}

func TestBucketFullLivenessReplacement(t *testing.T) {
	localID := make([]byte, NodeIDLen)
	svc, err := NewService("127.0.0.1:0", localID, 11111, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.conn.Close()

	// Fill bucket 16 (first bit differs from all-zero localID) with BucketSize nodes.
	base := make([]byte, NodeIDLen)
	base[0] = 0x80
	var oldest *Node
	for i := 0; i < BucketSize; i++ {
		id := append([]byte(nil), base...)
		id[63] = byte(i + 1)
		n := &Node{
			ID:   id,
			IP:   net.IPv4(127, 0, 0, byte(i+10)),
			Port: 20000 + i,
		}
		if i == 0 {
			oldest = n
		}
		svc.addOrProbeBucket(n)
	}
	if svc.table.Len() != BucketSize {
		t.Fatalf("expected full bucket of %d, got %d", BucketSize, svc.table.Len())
	}

	// Candidate 1 falls in the same bucket; oldest stays in table while a probe is queued.
	candAliveID := append([]byte(nil), base...)
	candAliveID[63] = 0xEE
	candAlive := &Node{ID: candAliveID, IP: net.IPv4(127, 0, 0, 200), Port: 21000}
	svc.addOrProbeBucket(candAlive)

	// Allow async ping goroutine a moment if it fired; regardless, pendingReplacements holds candAlive.
	oldestKey := addrKey(oldest.IP, oldest.Port)
	svc.pendingPingsMu.Lock()
	_, hasRepl := svc.pendingReplacements[oldestKey]
	if _, hasPing := svc.pendingPings[oldestKey]; !hasPing {
		svc.pendingPings[oldestKey] = &pendingPing{sentAt: time.Now(), ip: oldest.IP, port: oldest.Port}
	}
	svc.pendingPingsMu.Unlock()
	if !hasRepl {
		t.Fatal("expected pending replacement queued for full bucket")
	}

	// Case A: Oldest replies with solicited Pong -> oldest stays, candidate discarded.
	pongPkt, _ := EncodeMessage(MsgPong, &discoverpb.PongMessage{
		From: oldest.Endpoint(),
		Echo: 11111,
	})
	svc.handlePacket(pongPkt, &net.UDPAddr{IP: oldest.IP, Port: oldest.Port})

	hasOldest := false
	hasCandAlive := false
	for _, n := range svc.table.Entries() {
		if bytes.Equal(n.ID, oldest.ID) {
			hasOldest = true
		}
		if bytes.Equal(n.ID, candAlive.ID) {
			hasCandAlive = true
		}
	}
	if !hasOldest || hasCandAlive {
		t.Fatalf("expected live oldest kept and candidate rejected (hasOldest=%v hasCand=%v)", hasOldest, hasCandAlive)
	}

	// Because Pong moved oldest to MRU (index 0), the current LRU (oldest) at tail is node i=1.
	entries := svc.table.Closest(base, BucketSize)
	_ = entries
	// Find actual tail in bucket: probe with Candidate 2, then age its ping to expire.
	candDeadID := append([]byte(nil), base...)
	candDeadID[63] = 0xEF
	candDead := &Node{ID: candDeadID, IP: net.IPv4(127, 0, 0, 201), Port: 21001}
	svc.addOrProbeBucket(candDead)

	svc.pendingPingsMu.Lock()
	if len(svc.pendingReplacements) != 1 {
		svc.pendingPingsMu.Unlock()
		t.Fatalf("expected 1 pending replacement for second candidate, got %d", len(svc.pendingReplacements))
	}
	var lruKey string
	for k := range svc.pendingReplacements {
		lruKey = k
	}
	if pp := svc.pendingPings[lruKey]; pp != nil {
		pp.sentAt = time.Now().Add(-2 * pingTimeout)
	} else {
		host, _, _ := net.SplitHostPort(lruKey)
		svc.pendingPings[lruKey] = &pendingPing{
			sentAt: time.Now().Add(-2 * pingTimeout),
			ip:     net.ParseIP(host),
			port:   20001,
		}
	}
	svc.pendingPingsMu.Unlock()

	svc.evictTimedOutPings()

	promoted := false
	for _, n := range svc.table.Entries() {
		if bytes.Equal(n.ID, candDead.ID) {
			promoted = true
			break
		}
	}
	if !promoted || svc.table.Len() != BucketSize {
		t.Fatalf("expected timed-out LRU replacement promoted (promoted=%v len=%d)", promoted, svc.table.Len())
	}
}

func TestPongRecordsRTT(t *testing.T) {
	localID := bytes.Repeat([]byte{0x01}, NodeIDLen)
	peerID := bytes.Repeat([]byte{0x02}, NodeIDLen)
	svc, err := NewService("127.0.0.1:0", localID, 11111, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.conn.Close()

	peerUDP := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 19999}
	key := addrKey(peerUDP.IP, peerUDP.Port)
	svc.pendingPingsMu.Lock()
	svc.pendingPings[key] = &pendingPing{
		sentAt: time.Now().Add(-25 * time.Millisecond),
		ip:     peerUDP.IP,
		port:   peerUDP.Port,
	}
	svc.pendingPingsMu.Unlock()

	pongPkt, _ := EncodeMessage(MsgPong, &discoverpb.PongMessage{
		From: &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: 19999},
		Echo: 11111,
	})
	svc.handlePacket(pongPkt, peerUDP)

	entries := svc.table.Entries()
	if len(entries) != 1 {
		t.Fatalf("expected 1 node in table, got %d", len(entries))
	}
	if entries[0].RTT < 15*time.Millisecond {
		t.Fatalf("recorded RTT = %v, want >= 15ms", entries[0].RTT)
	}
}

func TestDiscoverHardeningSecurityAndLifecycle(t *testing.T) {
	localID := bytes.Repeat([]byte{0x01}, NodeIDLen)
	peerID := bytes.Repeat([]byte{0x02}, NodeIDLen)
	svc, err := NewService("127.0.0.1:0", localID, 11111, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc.Start()
	defer func() {
		// Verify double Stop() is idempotent and does not panic.
		svc.Stop()
		svc.Stop()
	}()

	// 1) Unbonded MsgFindNode is dropped (no UDP reflection amplification).
	attackerConn, err := NewConn("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer attackerConn.Close()
	attackerUDP := attackerConn.conn.LocalAddr().(*net.UDPAddr)

	svc.table.Add(&Node{ID: bytes.Repeat([]byte{0x33}, NodeIDLen), IP: net.IPv4(198, 51, 100, 1), Port: 18888})
	findPkt, _ := EncodeMessage(MsgFindNode, &discoverpb.FindNeighbours{
		From:     &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: int32(attackerUDP.Port)},
		TargetId: localID,
	})
	svc.handlePacket(findPkt, attackerUDP)

	buf := make([]byte, maxUDPPacket)
	_ = attackerConn.conn.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	if n, _, err := attackerConn.ReadFrom(buf); err == nil {
		t.Fatalf("expected unbonded FindNode to be dropped, got %d bytes", n)
	}

	// 2) Ping only bonds via Pong (does not poison table on bare Ping).
	pingPkt, _ := EncodeMessage(MsgPing, &discoverpb.PingMessage{
		From:    &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: int32(attackerUDP.Port)},
		Version: 11111,
	})
	svc.handlePacket(pingPkt, attackerUDP)
	if svc.table.Len() != 1 {
		t.Fatalf("unbonded MsgPing should not insert into table directly, got len=%d", svc.table.Len())
	}

	// Complete reverse Pong -> sender becomes bonded and is inserted, and FindNode now succeeds.
	pongPkt, _ := EncodeMessage(MsgPong, &discoverpb.PongMessage{
		From: &discoverpb.Endpoint{NodeId: peerID, Address: []byte("127.0.0.1"), Port: int32(attackerUDP.Port)},
		Echo: 11111,
	})
	svc.handlePacket(pongPkt, attackerUDP)
	if svc.table.Len() != 2 {
		t.Fatalf("expected bonded peer added after Pong, got len=%d", svc.table.Len())
	}
	svc.handlePacket(findPkt, attackerUDP)
	_ = attackerConn.conn.SetReadDeadline(time.Now().Add(time.Second))
	foundNeighbours := false
	for i := 0; i < 4; i++ {
		n, _, err := attackerConn.ReadFrom(buf)
		if err != nil {
			break
		}
		if typ, _, err := DecodeMessage(buf[:n]); err == nil && typ == MsgNeighbours {
			foundNeighbours = true
			break
		}
	}
	if !foundNeighbours {
		t.Fatal("expected MsgNeighbours after Peer completed Ping/Pong bond")
	}

	// 3) AddBootstrap deduplicates and caps seeds at maxBootstrapSeeds.
	var addrs []string
	for i := 0; i < maxBootstrapSeeds+50; i++ {
		addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", 30000+i))
		addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", 30000+i)) // duplicate
	}
	svc.AddBootstrap(addrs)
	svc.seedsMu.Lock()
	seedCount := len(svc.seeds)
	svc.seedsMu.Unlock()
	if seedCount > maxBootstrapSeeds {
		t.Fatalf("seedCount = %d, want <= %d", seedCount, maxBootstrapSeeds)
	}

	// 4) EndpointToNode with 0.0.0.0 + valid IPv6 prefers IPv6 instead of leaving n.IP=0.0.0.0.
	n := EndpointToNode(&discoverpb.Endpoint{
		NodeId:      peerID,
		Address:     []byte("0.0.0.0"),
		AddressIpv6: []byte("2001:db8::42"),
		Port:        18888,
	})
	if n == nil || n.IP == nil || n.IP.IsUnspecified() || !n.IP.Equal(net.ParseIP("2001:db8::42")) {
		t.Fatalf("0.0.0.0 + IPv6 EndpointToNode failed: %+v", n)
	}
}

func TestNodePreferIPDualStackParity(t *testing.T) {
	peerID := bytes.Repeat([]byte{0x42}, NodeIDLen)

	dual := EndpointToNode(&discoverpb.Endpoint{
		NodeId:      peerID,
		Address:     []byte("198.51.100.10"),
		AddressIpv6: []byte("2001:db8::10"),
		Port:        18888,
	})
	if got := dual.PreferIP(false); !got.Equal(net.IPv4(198, 51, 100, 10)) {
		t.Fatalf("dual.PreferIP(false) = %v, want 198.51.100.10", got)
	}
	if got := dual.PreferIP(true); !got.Equal(net.IPv4(198, 51, 100, 10)) {
		t.Fatalf("dual.PreferIP(true) = %v, want 198.51.100.10 (IPv4 preferred)", got)
	}

	v6Only := EndpointToNode(&discoverpb.Endpoint{
		NodeId:      peerID,
		AddressIpv6: []byte("2001:db8::20"),
		Port:        18888,
	})
	if got := v6Only.PreferIP(false); got != nil {
		t.Fatalf("v6Only.PreferIP(false) = %v, want nil", got)
	}
	if got := v6Only.PreferIP(true); !got.Equal(net.ParseIP("2001:db8::20")) {
		t.Fatalf("v6Only.PreferIP(true) = %v, want 2001:db8::20", got)
	}

	// On an IPv6-only local Service (no local IPv4 advertised), preferTargetIP
	// falls back to IPv6 for dual-stack peers matching java-tron NodeTest.ipV6CompatibleTest.
	v6Svc := &Service{
		localEP: &discoverpb.Endpoint{
			NodeId:      peerID,
			AddressIpv6: []byte("2001:db8::1"),
			Port:        18888,
		},
	}
	if got := v6Svc.preferTargetIP(dual, true); !got.Equal(net.ParseIP("2001:db8::10")) {
		t.Fatalf("IPv6-only local Service preferTargetIP(dual, true) = %v, want 2001:db8::10", got)
	}
	if got := v6Svc.preferTargetIP(EndpointToNode(&discoverpb.Endpoint{
		NodeId:  peerID,
		Address: []byte("198.51.100.30"),
		Port:    18888,
	}), true); got != nil {
		t.Fatalf("IPv6-only local Service preferTargetIP(v4Only, true) = %v, want nil", got)
	}
}

func TestDiscoverSetExternalIPTransitionsAndIPv6OnlyBootstrapRace(t *testing.T) {
	svc, err := NewServiceWithIPv6("127.0.0.1:0", GenerateNodeID(), 11111, true, nil)
	if err != nil {
		t.Fatalf("NewServiceWithIPv6: %v", err)
	}
	defer svc.Stop()
	svc.sendPingFn = func(target *net.UDPAddr, localEP, remoteEP *discoverpb.Endpoint, networkID int32) error {
		return nil
	}

	dual := EndpointToNode(&discoverpb.Endpoint{
		NodeId:      bytes.Repeat([]byte{0x99}, NodeIDLen),
		Address:     []byte("198.51.100.10"),
		AddressIpv6: []byte("2001:db8::10"),
		Port:        18888,
	})

	// Switch to IPv6-only: clears localEP.Address, filters IPv4 bootstrap seeds,
	// and selects IPv6 on dual-stack targets.
	svc.SetExternalIP("2001:db8::1")
	if svc.hasLocalIPv4() {
		t.Fatal("expected hasLocalIPv4() == false after SetExternalIP(IPv6)")
	}
	if got := svc.preferTargetIP(dual, true); !got.Equal(net.ParseIP("2001:db8::10")) {
		t.Fatalf("preferTargetIP after IPv6 transition = %v, want 2001:db8::10", got)
	}
	svc.AddBootstrap([]string{"198.51.100.99:18888", "[2001:db8::99]:18888"})
	svc.seedsMu.Lock()
	seedCount := len(svc.seeds)
	var firstSeedIP net.IP
	if seedCount > 0 {
		firstSeedIP = svc.seeds[0].IP
	}
	svc.seedsMu.Unlock()
	if seedCount != 1 || !firstSeedIP.Equal(net.ParseIP("2001:db8::99")) {
		t.Fatalf("IPv6-only AddBootstrap retained seeds = %d (first=%v), want 1 ([2001:db8::99])", seedCount, firstSeedIP)
	}

	// Switch back to dual-stack (IPv4 + IPv6): preferTargetIP must return IPv4 again.
	svc.SetExternalIP("203.0.113.1")
	svc.SetExternalIPv6("2001:db8::1")
	if !svc.hasLocalIPv4() {
		t.Fatal("expected hasLocalIPv4() == true after SetExternalIP(IPv4)")
	}
	if got := svc.preferTargetIP(dual, true); !got.Equal(net.IPv4(198, 51, 100, 10)) {
		t.Fatalf("preferTargetIP after IPv4 transition = %v, want 198.51.100.10", got)
	}

	// Concurrent SetExternalIP / SetExternalIPv6 transitions racing preferTargetIP & localEndpoint.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if i%2 == 0 {
				svc.SetExternalIP("2001:db8::1")
			} else {
				svc.SetExternalIP("203.0.113.1")
				svc.SetExternalIPv6("2001:db8::1")
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			ip := svc.preferTargetIP(dual, true)
			if !ip.Equal(net.IPv4(198, 51, 100, 10)) && !ip.Equal(net.ParseIP("2001:db8::10")) {
				t.Errorf("unexpected concurrent preferTargetIP = %v", ip)
				return
			}
			_ = svc.localEndpoint()
		}
	}()
	wg.Wait()
}

func deliverSolicitedPong(t *testing.T, s *Service, from *net.UDPAddr, ep *discoverpb.Endpoint) {
	t.Helper()
	s.pendingPings[from.String()] = &pendingPing{sentAt: time.Now(), ip: from.IP, port: from.Port, expectedID: ep.NodeId}
	data, err := EncodeMessage(MsgPong, &discoverpb.PongMessage{From: ep, Echo: s.networkID})
	if err != nil {
		t.Fatal(err)
	}
	s.handlePacket(data, from)
}

func TestPongAdmissionAndTCPPort(t *testing.T) {
	var got []string
	cfg := Config{ListenAddr: "127.0.0.1:0", NodeID: make([]byte, NodeIDLen), NetworkID: 1, OnNewPeer: func(addr string) { got = append(got, addr) }}
	s := newService(cfg, 19000)
	if s.localEndpoint().Port != 19000 {
		t.Fatal("UDP default lost")
	}
	cfg.TCPPort = 18888
	s = newService(cfg, 19000)
	if s.localEndpoint().Port != 18888 {
		t.Fatal("wrong advertised port")
	}
	from := &net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 19000}
	ep := &discoverpb.Endpoint{NodeId: bytes.Repeat([]byte{0x80}, NodeIDLen), Address: []byte("192.0.2.1"), Port: 18888}
	deliverSolicitedPong(t, s, from, ep)
	if len(got) != 1 || got[0] != "192.0.2.1:18888" || s.table.Entries()[0].Port != 19000 {
		t.Fatalf("split ports: got %v table=%v", got, s.table.Entries())
	}
	s.SetTCPPort(18889)
	deliverSolicitedPong(t, s, from, ep)
	if len(got) != 1 {
		t.Fatal("unexpected dial for port mismatch")
	}
	for i := 1; i <= 2; i++ {
		from.Port++
		ep.Port = int32(from.Port)
		ep.NodeId[63] = byte(i)
		deliverSolicitedPong(t, s, from, ep)
	}
	if len(got) != 2 || got[1] != "192.0.2.1:19001" || s.table.Len() != 2 {
		t.Fatalf("IP cap: got %v size=%d", got, s.table.Len())
	}
	// A queued replacement has not yet passed admission.
	for i := 0; i < BucketSize-2; i++ {
		id := bytes.Repeat([]byte{0x88}, NodeIDLen)
		id[63] = byte(i)
		s.table.Add(&Node{ID: id, IP: net.IPv4(127, 0, 0, 1), Port: 20000 + i})
	}
	from.IP = net.ParseIP("192.0.2.2")
	deliverSolicitedPong(t, s, from, ep)
	if len(got) != 2 {
		t.Fatal("unadmitted replacement dialed")
	}
}

func TestDiscoveryObservedFamilyOnly(t *testing.T) {
	for _, ip := range []string{"2001:db8:1::5", "192.0.2.1"} {
		s := newService(Config{NodeID: make([]byte, NodeIDLen), EnableIPv6: true}, 18888)
		for i := 0; i < 3; i++ {
			ep := &discoverpb.Endpoint{NodeId: bytes.Repeat([]byte{byte(0x80 + i)}, NodeIDLen), Address: []byte(fmt.Sprintf("203.0.113.%d", i+1)), AddressIpv6: []byte(fmt.Sprintf("2001:db8:2::%d", i+1)), Port: int32(18888 + i)}
			deliverSolicitedPong(t, s, &net.UDPAddr{IP: net.ParseIP(ip), Port: int(ep.Port)}, ep)
		}
		if s.table.Len() != maxBucketPerIP {
			t.Fatalf("IP cap for %s: %d", ip, s.table.Len())
		}
		probes := 0
		s.sendPingFn = func(dst *net.UDPAddr, _, remote *discoverpb.Endpoint, _ int32) error {
			probes++
			if dst.IP.String() != ip || string(remote.Address)+string(remote.AddressIpv6) != ip {
				t.Errorf("probe %v or gossip %v differs from sender %s", dst, remote, ip)
			}
			return nil
		}
		s.pingAll()
		if probes != maxBucketPerIP {
			t.Fatal("missing probes")
		}
	}
	if !ValidEndpoint(&discoverpb.Endpoint{NodeId: make([]byte, NodeIDLen), Address: []byte("255.255.255.255"), Port: 18888}) {
		t.Fatal("changed Java wire validation")
	}
	path := filepath.Join(t.TempDir(), "table.json")
	table := NewTable(make([]byte, NodeIDLen))
	table.Add(&Node{ID: randID(), IP: net.ParseIP("192.0.2.5"), IPv6: net.ParseIP("2001:db8::1"), Port: 1000})
	if err := table.Save(path); err != nil {
		t.Fatal(err)
	}
	if n, err := NewTable(make([]byte, NodeIDLen)).load(path, true); err != nil || n != 0 {
		t.Fatalf("old ambiguous address loaded: %d %v", n, err)
	}
}

func TestLookupIteratesToConvergenceAndStepLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, limit := range []int{2, kademliaMaxSteps + 1} {
			s := newService(Config{NodeID: make([]byte, NodeIDLen)}, 18888)
			add := func(i int) {
				id := make([]byte, NodeIDLen)
				id[i/8] = 0x80 >> (i % 8)
				s.table.Add(&Node{ID: id, IP: net.IPv4(127, 0, 0, 1), Port: 20000 + i})
			}
			add(0)
			rounds := 0
			start := time.Now()
			s.lookupRounds(s.localID, func(dst *net.UDPAddr, _ *discoverpb.Endpoint, target []byte) error {
				if dst.Port != 20000+rounds || !bytes.Equal(target, s.localID) || time.Since(start) != time.Duration(rounds)*kademliaWait {
					t.Fatalf("wave %d: %s, elapsed %v", rounds, dst, time.Since(start))
				}
				rounds++
				if rounds < limit {
					add(rounds)
				}
				return nil
			})
			if rounds != min(limit, kademliaMaxSteps) {
				t.Fatalf("rounds=%d limit=%d", rounds, limit)
			}
		}
	})
}
