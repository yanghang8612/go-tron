//go:build integration
// +build integration

package p2p

import (
	"bytes"
	"encoding/hex"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/p2p/discover"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
	"google.golang.org/protobuf/proto"
)

// TestJavaTronHandshake verifies that go-tron's p2p stack can complete the
// libp2p handshake with a running java-tron node.
//
// Requires the following env vars:
//
//	JAVA_TRON_ADDR     — "host:port" of a running java-tron node (e.g. "127.0.0.1:18888")
//	JAVA_TRON_NETWORK  — network ID the java-tron node uses (e.g. "11111" mainnet,
//	                     "201910292" Nile, "1" Shasta, or a custom test value)
//
// Run with:
//
//	JAVA_TRON_ADDR=127.0.0.1:18888 JAVA_TRON_NETWORK=11111 \
//	  go test -tags=integration ./p2p/ -run JavaTronHandshake -v
//
// See docs/dev/java-tron-local.md for how to stand up a local java-tron.
func TestJavaTronHandshake(t *testing.T) {
	addr := os.Getenv("JAVA_TRON_ADDR")
	if addr == "" {
		t.Skip("JAVA_TRON_ADDR not set; skipping (see docs/dev/java-tron-local.md)")
	}
	networkIDStr := os.Getenv("JAVA_TRON_NETWORK")
	if networkIDStr == "" {
		t.Fatal("JAVA_TRON_NETWORK must be set (e.g. 11111 for mainnet, 201910292 for Nile)")
	}
	networkID64, err := strconv.ParseInt(networkIDStr, 10, 32)
	if err != nil {
		t.Fatalf("parse JAVA_TRON_NETWORK: %v", err)
	}

	h := &testHandler{}
	srv := NewServer(ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   5,
		NodeID:     discover.GenerateNodeID(),
		NetworkID:  int32(networkID64),
		ExternalIP: "127.0.0.1",
	}, h)

	if err := srv.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer srv.Stop()

	// Dial the java-tron node. If handshake fails, AddPeer returns an error.
	if err := srv.AddPeer(addr); err != nil {
		t.Fatalf("handshake with java-tron at %s failed: %v", addr, err)
	}

	// Wait up to 5s for OnPeerConnected to fire on our side.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		connected := len(h.connected)
		h.mu.Unlock()
		if connected >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	h.mu.Lock()
	connected := len(h.connected)
	h.mu.Unlock()
	if connected == 0 {
		t.Fatalf("handshake completed but OnPeerConnected never fired; this suggests the peer registration step failed")
	}

	// libp2p handshake succeeded. After handshake java-tron sends its
	// TRON-layer Hello (code 0x20); we accept it but don't respond (the
	// bare testHandler has no TRON protocol). Java-tron may follow up with
	// SyncBlockChain (0x08) or stay silent — behaviour varies by version.
	// We only assert libp2p connectivity; app-layer sync is exercised by
	// scripts/system_test.sh.
	time.Sleep(3 * time.Second)

	h.mu.Lock()
	messageCount := len(h.messages)
	codeCounts := map[byte]int{}
	for _, m := range h.messages {
		codeCounts[m.code]++
	}
	h.mu.Unlock()

	t.Logf("libp2p interop OK — handshake passed, received %d app-layer message(s): %v",
		messageCount, codeCounts)
}

// TestJavaTronApplicationHello extends the libp2p interop probe through the
// TRON application Hello exchange. It is intentionally integration-only and
// takes the local canonical head block ID from the environment so operators
// can diagnose a historical sync peer without opening the production DB from
// a second process.
//
// Requires JAVA_TRON_ADDR, JAVA_TRON_NETWORK, and JAVA_TRON_HEAD_ID. The head
// ID must be the canonical 32-byte block ID (first eight bytes are the block
// number). JAVA_TRON_SOLID_ID is optional and defaults to the head ID.
// JAVA_TRON_GENESIS_ID is optional for Mainnet (11111) and Nile (201910292),
// and required for custom network IDs.
func TestJavaTronApplicationHello(t *testing.T) {
	addr := os.Getenv("JAVA_TRON_ADDR")
	if addr == "" {
		t.Skip("JAVA_TRON_ADDR not set")
	}
	networkID64, err := strconv.ParseInt(os.Getenv("JAVA_TRON_NETWORK"), 10, 32)
	if err != nil {
		t.Fatalf("parse JAVA_TRON_NETWORK: %v", err)
	}
	decodeBlockID := func(name string) ([]byte, int64) {
		t.Helper()
		text := os.Getenv(name)
		if text == "" && name == "JAVA_TRON_SOLID_ID" {
			text = os.Getenv("JAVA_TRON_HEAD_ID")
		}
		id, err := hex.DecodeString(text)
		if err != nil || len(id) != 32 {
			t.Fatalf("%s must be a 32-byte hex block ID", name)
		}
		num, err := strconv.ParseInt(text[:16], 16, 64)
		if err != nil {
			t.Fatalf("parse block number from %s: %v", name, err)
		}
		return id, num
	}
	headHash, headNum := decodeBlockID("JAVA_TRON_HEAD_ID")
	solidHash, solidNum := decodeBlockID("JAVA_TRON_SOLID_ID")
	genesisHash := resolveJavaTronGenesisHash(t, int32(networkID64))

	h := &testHandler{}
	srv := NewServer(ServerConfig{
		ListenAddr: ":0",
		MaxPeers:   5,
		NodeID:     discover.GenerateNodeID(),
		NetworkID:  int32(networkID64),
		ExternalIP: "127.0.0.1",
	}, h)
	if err := srv.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer srv.Stop()
	if err := srv.AddPeer(addr); err != nil {
		t.Fatalf("libp2p handshake with java-tron at %s failed: %v", addr, err)
	}
	peers := srv.Peers()
	if len(peers) != 1 {
		t.Fatalf("expected one connected peer, got %d", len(peers))
	}
	hello := &corepb.HelloMessage{
		From:      srv.LocalEndpoint(),
		Version:   int32(networkID64),
		Timestamp: time.Now().UnixMilli(),
		GenesisBlockId: &corepb.HelloMessage_BlockId{
			Hash:   genesisHash,
			Number: 0,
		},
		SolidBlockId: &corepb.HelloMessage_BlockId{
			Hash: solidHash, Number: solidNum,
		},
		HeadBlockId: &corepb.HelloMessage_BlockId{
			Hash: headHash, Number: headNum,
		},
	}
	payload, err := proto.Marshal(hello)
	if err != nil {
		t.Fatalf("marshal application hello: %v", err)
	}
	if !peers[0].TrySend(MsgHello, payload) {
		t.Fatal("send application hello dropped")
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		sawHelloOrDisconnect := false
		for _, message := range h.messages {
			if message.code == MsgHello || message.code == MsgDisconnect {
				sawHelloOrDisconnect = true
				break
			}
		}
		disconnectedCount := len(h.disconnected)
		h.mu.Unlock()
		if sawHelloOrDisconnect || disconnectedCount > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	wantBlockFetch := os.Getenv("JAVA_TRON_FETCH_BLOCK_ID") != ""
	hasTargetInventory := false
	sawChainInventory := false
	sawFetchedBlock := false
	var fetchNum int64
	h.mu.Lock()
	hasHello := false
	hasDisconnectMsg := false
	for _, message := range h.messages {
		hasHello = hasHello || message.code == MsgHello
		hasDisconnectMsg = hasDisconnectMsg || message.code == MsgDisconnect
	}
	messageCount := len(h.messages)
	alreadyDisconnected := len(h.disconnected) > 0
	h.mu.Unlock()
	if !wantBlockFetch && hasHello && !hasDisconnectMsg && !alreadyDisconnected {
		// java-tron sends its own Hello immediately upon transport connect,
		// before reading our Hello. Issue a post-Hello SYNC_BLOCK_CHAIN
		// anchored at genesis so a positive CHAIN_INVENTORY reply causally
		// proves java-tron accepted our Hello rather than racing ahead of an
		// asynchronous INCOMPATIBLE_CHAIN / UNEXPECTED_IDENTITY Disconnect.
		syncRequest, err := proto.Marshal(&corepb.ChainInventory{
			Ids: []*corepb.ChainInventory_BlockId{{
				Hash: genesisHash, Number: 0,
			}},
		})
		if err != nil {
			t.Fatalf("marshal post-hello sync confirmation: %v", err)
		}
		if !peers[0].TrySend(MsgSyncBlockChain, syncRequest) {
			t.Fatal("send post-hello sync confirmation dropped")
		}
		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			h.mu.Lock()
			done := len(h.disconnected) > 0
			for _, message := range h.messages[messageCount:] {
				if message.code == MsgChainInventory {
					sawChainInventory = true
					done = true
				}
				if message.code == MsgDisconnect {
					done = true
				}
			}
			h.mu.Unlock()
			if done {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	if wantBlockFetch && hasHello && !hasDisconnectMsg && !alreadyDisconnected {
		var fetchHash []byte
		fetchHash, fetchNum = decodeBlockID("JAVA_TRON_FETCH_BLOCK_ID")
		syncRequest, err := proto.Marshal(&corepb.ChainInventory{
			Ids: []*corepb.ChainInventory_BlockId{{
				Hash: headHash, Number: headNum,
			}},
		})
		if err != nil {
			t.Fatalf("marshal sync-chain request: %v", err)
		}
		if !peers[0].TrySend(MsgSyncBlockChain, syncRequest) {
			t.Fatal("send sync-chain request dropped")
		}
		t.Logf("requested chain inventory after block=%d", headNum)
		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			h.mu.Lock()
			for _, message := range h.messages[messageCount:] {
				if message.code != MsgChainInventory {
					continue
				}
				sawChainInventory = true
				var inventory corepb.ChainInventory
				if proto.Unmarshal(message.payload, &inventory) == nil {
					for _, id := range inventory.Ids {
						hasTargetInventory = hasTargetInventory || bytes.Equal(id.Hash, fetchHash)
					}
				}
			}
			disconnectedCount := len(h.disconnected)
			h.mu.Unlock()
			if hasTargetInventory || disconnectedCount > 0 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if hasTargetInventory {
			h.mu.Lock()
			messageCount = len(h.messages)
			h.mu.Unlock()
			request, err := proto.Marshal(&corepb.Inventory{
				Type: corepb.Inventory_BLOCK,
				Ids:  [][]byte{fetchHash},
			})
			if err != nil {
				t.Fatalf("marshal block fetch request: %v", err)
			}
			if !peers[0].TrySend(MsgFetchInvData, request) {
				t.Fatal("send block fetch request dropped")
			}
			t.Logf("requested historical block=%d", fetchNum)
			deadline = time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				h.mu.Lock()
				done := len(h.disconnected) > 0
				for _, message := range h.messages[messageCount:] {
					if message.code == MsgBlock {
						sawFetchedBlock = true
						done = true
					}
					if message.code == MsgDisconnect {
						done = true
					}
				}
				h.mu.Unlock()
				if done {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
		}
	}
	h.mu.Lock()
	messages := append([]struct {
		code    byte
		payload []byte
	}(nil), h.messages...)
	disconnected := len(h.disconnected)
	h.mu.Unlock()
	sawRemoteHello := false
	for _, message := range messages {
		switch message.code {
		case MsgHello:
			var remote corepb.HelloMessage
			if err := proto.Unmarshal(message.payload, &remote); err != nil {
				t.Fatalf("remote malformed Hello: %v", err)
			}
			sawRemoteHello = true
			t.Logf("remote Hello: version=%d head=%d solid=%d lowest=%d codeVersion=%q",
				remote.Version, remote.GetHeadBlockId().GetNumber(),
				remote.GetSolidBlockId().GetNumber(), remote.LowestBlockNum, remote.CodeVersion)
		case MsgDisconnect:
			var remote corepb.DisconnectMessage
			if err := proto.Unmarshal(message.payload, &remote); err != nil {
				t.Fatalf("remote malformed Disconnect: %v", err)
			}
			t.Fatalf("remote Disconnect: reason=%s", remote.Reason)
		case MsgBlock:
			var remote corepb.Block
			if err := proto.Unmarshal(message.payload, &remote); err != nil {
				t.Fatalf("remote malformed Block: %v", err)
			}
			t.Logf("remote Block: number=%d bytes=%d",
				remote.GetBlockHeader().GetRawData().GetNumber(), len(message.payload))
		case MsgChainInventory:
			var remote corepb.ChainInventory
			if err := proto.Unmarshal(message.payload, &remote); err != nil {
				t.Fatalf("remote malformed ChainInventory: %v", err)
			}
			first, last := int64(0), int64(0)
			if len(remote.Ids) > 0 {
				first = remote.Ids[0].Number
				last = remote.Ids[len(remote.Ids)-1].Number
			}
			t.Logf("remote ChainInventory: ids=%d first=%d last=%d remain=%d",
				len(remote.Ids), first, last, remote.RemainNum)
		default:
			t.Logf("remote application message: code=%s payload=%d bytes", MsgName(message.code), len(message.payload))
		}
	}
	if !sawRemoteHello {
		t.Fatalf("did not receive remote application Hello (messages=%d disconnected=%d cause=%q)",
			len(messages), disconnected, peers[0].DisconnectCause())
	}
	if disconnected > 0 {
		t.Fatalf("peer unexpectedly disconnected during application probe (cause=%q)", peers[0].DisconnectCause())
	}
	if !wantBlockFetch && !sawChainInventory {
		t.Fatal("did not receive post-Hello ChainInventory confirmation from remote peer")
	}
	if wantBlockFetch && !hasTargetInventory {
		t.Fatalf("target block #%d not advertised in remote ChainInventory", fetchNum)
	}
	if wantBlockFetch && !sawFetchedBlock {
		t.Fatalf("did not receive requested historical block #%d", fetchNum)
	}
	t.Logf("application probe complete: messages=%d disconnected=%d cause=%q",
		len(messages), disconnected, peers[0].DisconnectCause())
}

func resolveJavaTronGenesisHash(t *testing.T, networkID int32) []byte {
	t.Helper()
	if raw := os.Getenv("JAVA_TRON_GENESIS_ID"); raw != "" {
		id, err := hex.DecodeString(raw)
		if err != nil || len(id) != 32 {
			t.Fatalf("JAVA_TRON_GENESIS_ID must be a 32-byte hex block ID")
		}
		num, err := strconv.ParseInt(raw[:16], 16, 64)
		if err != nil || num != 0 {
			t.Fatalf("JAVA_TRON_GENESIS_ID must carry block number 0, got %d (err=%v)", num, err)
		}
		return id
	}
	switch networkID {
	case params.MainnetNetworkID:
		return append([]byte(nil), params.MainnetGenesisHash.Bytes()...)
	case params.NileNetworkID:
		return append([]byte(nil), params.NileGenesisHash.Bytes()...)
	default:
		t.Fatalf("JAVA_TRON_GENESIS_ID must be set for custom JAVA_TRON_NETWORK=%d", networkID)
		return nil
	}
}

// TestJavaTronDiscoverPing verifies UDP discovery ping/pong works against a
// running java-tron node. This exercises only the UDP layer, not TCP.
//
// Requires: JAVA_TRON_ADDR, JAVA_TRON_NETWORK (same as above).
func TestJavaTronDiscoverPing(t *testing.T) {
	addr := os.Getenv("JAVA_TRON_ADDR")
	if addr == "" {
		t.Skip("JAVA_TRON_ADDR not set")
	}
	networkIDStr := os.Getenv("JAVA_TRON_NETWORK")
	if networkIDStr == "" {
		t.Fatal("JAVA_TRON_NETWORK must be set")
	}
	networkID64, err := strconv.ParseInt(networkIDStr, 10, 32)
	if err != nil {
		t.Fatalf("parse JAVA_TRON_NETWORK: %v", err)
	}

	nodeID := discover.GenerateNodeID()
	// Capture pong via a callback into a channel.
	pongRecv := make(chan string, 1)

	// Bind to 0.0.0.0 so the kernel picks a routable source for the outbound
	// ping — required when JAVA_TRON_ADDR points at a public seed.
	svc, err := discover.NewService(":0", nodeID, int32(networkID64), func(peerAddr string) {
		select {
		case pongRecv <- peerAddr:
		default:
		}
	})
	if err != nil {
		t.Fatalf("discover.NewService: %v", err)
	}
	svc.Start()
	defer svc.Stop()

	svc.AddBootstrap([]string{addr})

	select {
	case peer := <-pongRecv:
		t.Logf("received pong from java-tron: peer=%s", peer)
	case <-time.After(10 * time.Second):
		t.Fatalf("no pong from java-tron at %s within 10s", addr)
	}
}

// TestJavaTronStatusProbe verifies active STATUS (0xFC) probing against a
// running java-tron node.
//
// Requires: JAVA_TRON_ADDR, JAVA_TRON_NETWORK.
func TestJavaTronStatusProbe(t *testing.T) {
	addr := os.Getenv("JAVA_TRON_ADDR")
	if addr == "" {
		t.Skip("JAVA_TRON_ADDR not set")
	}
	networkIDStr := os.Getenv("JAVA_TRON_NETWORK")
	if networkIDStr == "" {
		t.Fatal("JAVA_TRON_NETWORK must be set")
	}
	networkID64, err := strconv.ParseInt(networkIDStr, 10, 32)
	if err != nil {
		t.Fatalf("parse JAVA_TRON_NETWORK: %v", err)
	}
	localEP := buildEndpoint("127.0.0.1", 18899, discover.GenerateNodeID())
	res, err := ProbeStatus(addr, localEP, int32(networkID64), Libp2pProtocolVersion, 30, 0, 5*time.Second)
	if err != nil {
		t.Fatalf("ProbeStatus(%s): %v", addr, err)
	}
	t.Logf("java-tron STATUS probe: networkId=%d version=%d maxConn=%d curConn=%d remain=%d rtt=%v",
		res.Status.NetworkId, res.Status.Version, res.Status.MaxConnections,
		res.Status.CurrentConnections, res.RemainConnections, res.RTT)
}

// TestDiscoveryWireIn verifies the M3.5 production wire-in: when a Server is
// constructed with Discovery set and SeedNodes empty, AddBootstrap'ing a
// single seed must produce > 1 connected peer within 60s — proving discovery
// found neighbours beyond the bootstrap and dialed them via the onNewPeer
// callback. (PLAN.md M3.5 step 3.)
//
// Threshold: > 1 connected peers. The plan's original "> 5 in 30s" wording
// is too tight: discoverCycle is 7.2s and a real seed's NEIGHBOURS reply may
// only contain ~1-2 reachable peers per round. > 1 within 60s is the minimal
// proof that discovery graduated past the bootstrap.
//
// Requires:
//
//	JAVA_TRON_ADDR     — "host:port" of a reachable mainnet/testnet seed (UDP+TCP open)
//	JAVA_TRON_NETWORK  — network ID (e.g. "11111" mainnet)
func TestDiscoveryWireIn(t *testing.T) {
	addr := os.Getenv("JAVA_TRON_ADDR")
	if addr == "" {
		t.Skip("JAVA_TRON_ADDR not set")
	}
	networkIDStr := os.Getenv("JAVA_TRON_NETWORK")
	if networkIDStr == "" {
		t.Fatal("JAVA_TRON_NETWORK must be set")
	}
	networkID64, err := strconv.ParseInt(networkIDStr, 10, 32)
	if err != nil {
		t.Fatalf("parse JAVA_TRON_NETWORK: %v", err)
	}

	nodeID := discover.GenerateNodeID()
	// Bind to 0.0.0.0 (":0") so the kernel can pick a routable source IP
	// for the outbound UDP ping. Binding to 127.0.0.1 would force a
	// localhost source and fail with "can't assign requested address" when
	// the seed is on the public internet.
	discSvc, err := discover.NewService(":0", nodeID, int32(networkID64), nil)
	if err != nil {
		t.Fatalf("discover.NewService: %v", err)
	}

	h := &testHandler{}
	srv := NewServer(ServerConfig{
		ListenAddr: ":0",
		MaxPeers:   30,
		// SeedNodes intentionally left empty — the bootstrap arrives via
		// AddBootstrap() through the discovery service, mirroring how
		// gtron(1) wires the production binary.
		Discovery:  discSvc,
		NodeID:     nodeID,
		NetworkID:  int32(networkID64),
		ExternalIP: "127.0.0.1",
	}, h)
	discSvc.SetOnNewPeer(func(peerAddr string) {
		_ = srv.AddPeer(peerAddr)
	})

	if err := srv.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer srv.Stop()

	// The Server.Start path calls Discovery.Start + AddBootstrap(SeedNodes).
	// Since SeedNodes is empty, we inject the bootstrap manually here.
	discSvc.AddBootstrap([]string{addr})

	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if srv.PeerCount() > 1 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	count := srv.PeerCount()
	if count <= 1 {
		t.Fatalf("discovery only produced %d peers within 60s; expected > 1 (lookup of neighbours never converged)", count)
	}
	t.Logf("discovery wire-in OK: %d peers connected after AddBootstrap of %s", count, addr)
}

func TestJavaTronInteropHelpers(t *testing.T) {
	t.Setenv("JAVA_TRON_GENESIS_ID", "")
	if got := resolveJavaTronGenesisHash(t, params.MainnetNetworkID); !bytes.Equal(got, params.MainnetGenesisHash.Bytes()) {
		t.Fatalf("Mainnet genesis hash mismatch: %x", got)
	}
	if got := resolveJavaTronGenesisHash(t, params.NileNetworkID); !bytes.Equal(got, params.NileGenesisHash.Bytes()) {
		t.Fatalf("Nile genesis hash mismatch: %x", got)
	}
	customGenesis := append(make([]byte, 8), bytes.Repeat([]byte{0xab}, 24)...)
	t.Setenv("JAVA_TRON_GENESIS_ID", hex.EncodeToString(customGenesis))
	if got := resolveJavaTronGenesisHash(t, 4242); !bytes.Equal(got, customGenesis) {
		t.Fatalf("custom genesis hash mismatch: %x", got)
	}
	t.Setenv("JAVA_TRON_GENESIS_ID", "")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	peerNodeID := discover.GenerateNodeID()
	peerHead := append([]byte{0, 0, 0, 0, 0, 0, 0, 5}, bytes.Repeat([]byte{0x55}, 24)...)
	done := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		code, payload, err := ReadMsg(c)
		if err != nil || code != MsgLibp2pHello {
			done <- err
			return
		}
		var transportHello p2ppb.HelloMessage
		if err := proto.Unmarshal(payload, &transportHello); err != nil {
			done <- err
			return
		}
		replyTransport, _ := EncodeHello(BuildHelloMessage(&corepb.Endpoint{
			Address: []byte("127.0.0.1"),
			Port:    int32(ln.Addr().(*net.TCPAddr).Port),
			NodeId:  peerNodeID,
		}, params.NileNetworkID, 0))
		if err := WriteMsg(c, MsgLibp2pHello, replyTransport); err != nil {
			done <- err
			return
		}
		appHello := &corepb.HelloMessage{
			From: &corepb.Endpoint{
				Address: []byte("127.0.0.1"),
				Port:    int32(ln.Addr().(*net.TCPAddr).Port),
				NodeId:  peerNodeID,
			},
			Version:        params.NileNetworkID,
			Timestamp:      time.Now().UnixMilli(),
			GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: params.NileGenesisHash.Bytes(), Number: 0},
			SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: peerHead, Number: 5},
			HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: peerHead, Number: 5},
		}
		appBytes, _ := proto.Marshal(appHello)
		if err := sendWrapped(c, MsgHello, appBytes); err != nil {
			done <- err
			return
		}
		body, err := ReadFrameBody(c)
		if err != nil {
			done <- err
			return
		}
		appCode, appPayload, err := UnwrapPostHandshake(body)
		if err != nil || appCode != MsgHello {
			done <- err
			return
		}
		var clientAppHello corepb.HelloMessage
		if err := proto.Unmarshal(appPayload, &clientAppHello); err != nil {
			done <- err
			return
		}
		if !bytes.Equal(clientAppHello.GetFrom().GetNodeId(), transportHello.GetFrom().GetNodeId()) {
			done <- net.InvalidAddrError("transport and app Hello NodeId diverged")
			return
		}
		if !bytes.Equal(clientAppHello.GetGenesisBlockId().GetHash(), params.NileGenesisHash.Bytes()) {
			done <- net.InvalidAddrError("expected Nile genesis hash in app Hello")
			return
		}
		done <- nil
	}()

	t.Setenv("JAVA_TRON_ADDR", ln.Addr().String())
	t.Setenv("JAVA_TRON_NETWORK", strconv.Itoa(int(params.NileNetworkID)))
	conn, localEP := dialAndHandshakeWithEndpoint(t)
	defer conn.Close()
	peerHello, err := readAppHello(conn)
	if err != nil {
		t.Fatalf("readAppHello: %v", err)
	}
	reply := buildReplyHello(localEP, peerHello, true)
	replyBytes, err := proto.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	if err := sendWrapped(conn, MsgHello, replyBytes); err != nil {
		t.Fatalf("sendWrapped: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("mock java-tron v4.8.3 check failed: %v", err)
	}
}

// mockJavaTransport handles STATUS and HELLO, returning an initiator only
// when the transport connection should proceed to the application layer.
func mockJavaTransport(conn net.Conn, peerEP *corepb.Endpoint, networkID int32) *p2ppb.HelloMessage {
	code, payload, err := ReadMsg(conn)
	if err != nil {
		return nil
	}
	if code == MsgLibp2pStatus {
		statusBytes, _ := EncodeStatus(BuildStatusMessage(peerEP, networkID, 30, 1))
		_ = WriteMsg(conn, MsgLibp2pStatus, statusBytes)
		return nil
	}
	if code != MsgLibp2pHello {
		return nil
	}
	initiator, err := ParseHello(payload)
	if err != nil {
		return nil
	}
	hello := BuildHelloMessage(peerEP, networkID, DisconnectCodeNormal)
	hello.Timestamp = initiator.Timestamp
	if initiator.NetworkId != networkID {
		hello.Code = DisconnectCodeDifferentVersion
	}
	reply, _ := EncodeHello(hello)
	if err := WriteMsg(conn, MsgLibp2pHello, reply); err != nil || hello.Code != DisconnectCodeNormal {
		return nil
	}
	return initiator
}

func TestMockJavaTransportReplies(t *testing.T) {
	ep := buildEndpoint("127.0.0.1", 18888, discover.GenerateNodeID())
	local := buildEndpoint("127.0.0.1", 18889, discover.GenerateNodeID())
	for _, test := range []struct {
		code     byte
		network  int32
		wantCode int32
	}{{MsgLibp2pHello, 1, 0}, {MsgLibp2pHello, 2, 2}, {MsgLibp2pStatus, 1, 0}} {
		a, b := net.Pipe()
		_ = b.SetDeadline(time.Now().Add(time.Second))
		done := make(chan bool, 1)
		go func() { defer a.Close(); done <- mockJavaTransport(a, ep, 1) != nil }()
		if test.code == MsgLibp2pStatus {
			result, err := exchangeStatus(b, local, test.network, 30, 1)
			if err != nil || result.Status.Version != 0 {
				t.Fatalf("STATUS: %v %v", result, err)
			}
		} else {
			hello := BuildHelloMessage(local, test.network, 0)
			hello.Timestamp = 1234
			wire, _ := EncodeHello(hello)
			if err := WriteMsg(b, test.code, wire); err != nil {
				t.Fatal(err)
			}
			code, reply, err := ReadMsg(b)
			if err != nil || code != test.code {
				t.Fatalf("HELLO: %x %v", code, err)
			}
			response, err := ParseHello(reply)
			if err != nil || response.Code != test.wantCode || response.Timestamp != 1234 {
				t.Fatalf("HELLO: %v %v", response, err)
			}
		}
		b.Close()
		if proceed := <-done; proceed != (test.code == MsgLibp2pHello && test.wantCode == 0) {
			t.Fatalf("unexpected admission: %v", test)
		}
	}
}

func startMockJavaTronV483Peer(t *testing.T, networkID int32, genesisHash []byte, rejectDelay time.Duration) (addr string, block1ID, headID []byte) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	peerNodeID := discover.GenerateNodeID()
	peerPort := int32(ln.Addr().(*net.TCPAddr).Port)
	peerEP := &corepb.Endpoint{
		Address: []byte("127.0.0.1"),
		Port:    peerPort,
		NodeId:  peerNodeID,
	}
	block1ID = append([]byte{0, 0, 0, 0, 0, 0, 0, 1}, bytes.Repeat([]byte{0x11}, 24)...)
	headID = append([]byte{0, 0, 0, 0, 0, 0, 0, 5}, bytes.Repeat([]byte{0x55}, 24)...)
	txID := bytes.Repeat([]byte{0xaa}, 32)

	sendAppDisconnect := func(c net.Conn, reason corepb.ReasonCode) {
		if rejectDelay > 0 {
			time.Sleep(rejectDelay)
		}
		b, _ := proto.Marshal(&corepb.DisconnectMessage{Reason: reason})
		_ = sendWrapped(c, MsgDisconnect, b)
	}

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				transportHello := mockJavaTransport(conn, peerEP, networkID)
				if transportHello == nil {
					return
				}

				// Mirror java-tron HandshakeService.startHandshake: send our
				// application Hello immediately upon transport connect before
				// reading the client's application Hello.
				appHelloBytes, _ := proto.Marshal(&corepb.HelloMessage{
					From:           peerEP,
					Version:        networkID,
					Timestamp:      time.Now().UnixMilli(),
					GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: genesisHash, Number: 0},
					SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: block1ID, Number: 1},
					HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: headID, Number: 5},
					CodeVersion:    []byte("4.8.3"),
				})
				if err := sendWrapped(conn, MsgHello, appHelloBytes); err != nil {
					return
				}

				appAccepted := false
				for {
					body, err := ReadFrameBody(conn)
					if err != nil {
						return
					}
					mcode, mpayload, err := UnwrapPostHandshake(body)
					if err != nil {
						return
					}
					switch mcode {
					case MsgLibp2pKeepAlivePing:
						_ = sendWrapped(conn, MsgLibp2pKeepAlivePong, encodeKeepAlive())
					case MsgLibp2pKeepAlivePong:
					case MsgLibp2pDisconnect:
						return
					case MsgDisconnect:
						return
					case MsgHello:
						if appAccepted {
							sendAppDisconnect(conn, corepb.ReasonCode_BAD_PROTOCOL)
							return
						}
						var ch corepb.HelloMessage
						if err := proto.Unmarshal(mpayload, &ch); err != nil {
							sendAppDisconnect(conn, corepb.ReasonCode_BAD_PROTOCOL)
							return
						}
						if ch.From != nil && !bytes.Equal(ch.From.NodeId, transportHello.GetFrom().GetNodeId()) {
							sendAppDisconnect(conn, corepb.ReasonCode_UNEXPECTED_IDENTITY)
							return
						}
						if ch.Version != networkID {
							sendAppDisconnect(conn, corepb.ReasonCode_INCOMPATIBLE_VERSION)
							return
						}
						if !bytes.Equal(ch.GetGenesisBlockId().GetHash(), genesisHash) {
							sendAppDisconnect(conn, corepb.ReasonCode_INCOMPATIBLE_CHAIN)
							return
						}
						appAccepted = true
						invBytes, _ := proto.Marshal(&corepb.Inventory{
							Type: corepb.Inventory_TRX,
							Ids:  [][]byte{txID},
						})
						_ = sendWrapped(conn, MsgInventory, invBytes)
					default:
						if !appAccepted {
							sendAppDisconnect(conn, corepb.ReasonCode_BAD_PROTOCOL)
							return
						}
						switch mcode {
						case MsgPing:
							// java-tron TronMessageFactory rejects 0x22 P2P_PING with NO_SUCH_MESSAGE.
							sendAppDisconnect(conn, corepb.ReasonCode_NO_SUCH_MESSAGE)
							return
						case MsgSyncBlockChain:
							ciBytes, _ := proto.Marshal(&corepb.ChainInventory{
								Ids: []*corepb.ChainInventory_BlockId{
									{Hash: genesisHash, Number: 0},
									{Hash: block1ID, Number: 1},
									{Hash: headID, Number: 5},
								},
							})
							_ = sendWrapped(conn, MsgChainInventory, ciBytes)
						case MsgFetchInvData:
							var req corepb.Inventory
							if err := proto.Unmarshal(mpayload, &req); err != nil || len(req.Ids) == 0 {
								sendAppDisconnect(conn, corepb.ReasonCode_BAD_PROTOCOL)
								return
							}
							if req.Type == corepb.Inventory_TRX {
								trxsBytes, _ := proto.Marshal(&corepb.Transactions{
									Transactions: []*corepb.Transaction{{
										RawData: &corepb.TransactionRaw{
											Contract: []*corepb.Transaction_Contract{{
												Type: corepb.Transaction_Contract_TransferContract,
											}},
										},
									}},
								})
								_ = sendWrapped(conn, MsgTrxs, trxsBytes)
							} else {
								num := int64(1)
								parent := genesisHash
								if bytes.Equal(req.Ids[0], headID) {
									num = 5
									parent = block1ID
								}
								blkBytes, _ := proto.Marshal(&corepb.Block{
									BlockHeader: &corepb.BlockHeader{
										RawData: &corepb.BlockHeaderRaw{
											Number:         num,
											ParentHash:     parent,
											Timestamp:      1_700_000_003_000,
											TxTrieRoot:     bytes.Repeat([]byte{0x22}, 32),
											WitnessAddress: append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...),
											Version:        41,
										},
										WitnessSignature: bytes.Repeat([]byte{0x44}, 65),
									},
								})
								_ = sendWrapped(conn, MsgBlock, blkBytes)
							}
						default:
							sendAppDisconnect(conn, corepb.ReasonCode_NO_SUCH_MESSAGE)
							return
						}
					}
				}
			}(c)
		}
	}()

	return ln.Addr().String(), block1ID, headID
}

// TestJavaTronMockV483EndToEndFlows drives the real integration test entrypoints
// against an in-process protocol-faithful java-tron v4.8.3 Nile peer (enforcing
// immediate startHandshake Hello, NodeId identity parity, GenesisBlockId parity,
// NO_SUCH_MESSAGE on legacy 0x22 MsgPing, libp2p 0xFF->0xFE keepalives, and
// MsgTrxs 0x03 responses) and verifies delayed handshake rejections never race
// to a false-green pass.
func TestJavaTronMockV483EndToEndFlows(t *testing.T) {
	addr, block1ID, _ := startMockJavaTronV483Peer(t, params.NileNetworkID, params.NileGenesisHash.Bytes(), 30*time.Millisecond)
	t.Setenv("JAVA_TRON_ADDR", addr)
	t.Setenv("JAVA_TRON_NETWORK", strconv.Itoa(int(params.NileNetworkID)))
	t.Setenv("JAVA_TRON_HEAD_ID", hex.EncodeToString(block1ID))
	t.Setenv("JAVA_TRON_SOLID_ID", hex.EncodeToString(block1ID))
	t.Setenv("JAVA_TRON_GENESIS_ID", "")
	t.Setenv("JAVA_TRON_FETCH_BLOCK_ID", "")
	t.Setenv("JAVA_TRON_FLOW_DURATION", "1200ms")

	t.Run("StatusProbe", TestJavaTronStatusProbe)
	t.Run("P2PMessageCompleteness", TestP2PMessageCompleteness)
	t.Run("ProbeJavaTronGenesis", TestProbeJavaTronGenesis)
	t.Run("AppLayerMessageFlow", TestAppLayerMessageFlow)
	t.Run("ApplicationHello_PostHelloConfirmed", TestJavaTronApplicationHello)
	t.Run("ApplicationHello_WithHistoricalBlockFetch", func(t *testing.T) {
		t.Setenv("JAVA_TRON_FETCH_BLOCK_ID", hex.EncodeToString(block1ID))
		TestJavaTronApplicationHello(t)
	})

	// Negative proof: when a peer sends its initial Hello immediately and rejects
	// our wrong-genesis Hello 30ms later with INCOMPATIBLE_CHAIN, our post-Hello
	// SYNC_BLOCK_CHAIN confirmation guarantees we catch the Disconnect rather than
	// returning false green upon seeing the peer's initial Hello.
	t.Run("DelayedIncompatibleChainDisconnectNeverRacesGreen", func(t *testing.T) {
		h := &testHandler{}
		srv := NewServer(ServerConfig{
			ListenAddr: "127.0.0.1:0",
			MaxPeers:   5,
			NodeID:     discover.GenerateNodeID(),
			NetworkID:  params.NileNetworkID,
			ExternalIP: "127.0.0.1",
		}, h)
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		defer srv.Stop()
		if err := srv.AddPeer(addr); err != nil {
			t.Fatal(err)
		}
		peer := srv.Peers()[0]
		badHello, _ := proto.Marshal(&corepb.HelloMessage{
			From:           srv.LocalEndpoint(),
			Version:        params.NileNetworkID,
			Timestamp:      time.Now().UnixMilli(),
			GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: params.MainnetGenesisHash.Bytes(), Number: 0},
			SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: block1ID, Number: 1},
			HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: block1ID, Number: 1},
		})
		if !peer.TrySend(MsgHello, badHello) {
			t.Fatal("send bad Hello dropped")
		}
		syncReq, _ := proto.Marshal(&corepb.ChainInventory{
			Ids: []*corepb.ChainInventory_BlockId{{Hash: params.MainnetGenesisHash.Bytes(), Number: 0}},
		})
		if !peer.TrySend(MsgSyncBlockChain, syncReq) {
			t.Fatal("send sync confirmation dropped")
		}
		deadline := time.Now().Add(2 * time.Second)
		var disconnectReason corepb.ReasonCode
		sawDisconnect := false
		sawChainInv := false
		for time.Now().Before(deadline) {
			h.mu.Lock()
			for _, m := range h.messages {
				if m.code == MsgChainInventory {
					sawChainInv = true
				}
				if m.code == MsgDisconnect {
					var dm corepb.DisconnectMessage
					if proto.Unmarshal(m.payload, &dm) == nil {
						disconnectReason = dm.Reason
						sawDisconnect = true
					}
				}
			}
			h.mu.Unlock()
			if sawDisconnect {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if sawChainInv {
			t.Fatal("peer unexpectedly answered SYNC_BLOCK_CHAIN after bad-genesis Hello")
		}
		if !sawDisconnect || disconnectReason != corepb.ReasonCode_INCOMPATIBLE_CHAIN {
			t.Fatalf("expected INCOMPATIBLE_CHAIN disconnect, got saw=%v reason=%v", sawDisconnect, disconnectReason)
		}
	})
}
