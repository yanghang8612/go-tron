package net

import (
	stdnet "net"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var (
	chainInventoryDecodeBenchmarkIDs    []decodedChainInventoryID
	chainInventoryDecodeBenchmarkRemain int64
	chainInventoryDecodeBenchmarkHash   tcommon.Hash
)

func chainInventoryFixture(t testing.TB, count int) []byte {
	t.Helper()
	ids := make([]*corepb.ChainInventory_BlockId, count)
	for index := range ids {
		hash := tcommon.Hash{0xa1, byte(index), byte(index >> 8), byte(index >> 16)}
		ids[index] = &corepb.ChainInventory_BlockId{Hash: hash[:], Number: int64(index + 1)}
	}
	payload, err := proto.Marshal(&corepb.ChainInventory{Ids: ids, RemainNum: 1234})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func generatedChainInventoryValues(payload []byte) ([]decodedChainInventoryID, int64, error) {
	var inventory corepb.ChainInventory
	if err := proto.Unmarshal(payload, &inventory); err != nil {
		return nil, 0, err
	}
	ids := make([]decodedChainInventoryID, len(inventory.Ids))
	for index, id := range inventory.Ids {
		rawHash := id.GetHash()
		ids[index] = decodedChainInventoryID{
			hash:    wireBlockHash(tcommon.BytesToHash(rawHash), id.GetNumber()),
			hashLen: len(rawHash),
			number:  id.GetNumber(),
		}
	}
	return ids, inventory.RemainNum, nil
}

func assertChainInventoryDecodeMatchesGenerated(t *testing.T, payload []byte) {
	t.Helper()
	wantIDs, wantRemain, wantErr := generatedChainInventoryValues(payload)
	gotIDs, gotRemain, gotOK := decodeChainInventoryLimit(payload, 0)
	if gotOK != (wantErr == nil) {
		t.Fatalf("decode status: optimized=%v generated=%v payload=%x", gotOK, wantErr, payload)
	}
	if !gotOK {
		return
	}
	if gotRemain != wantRemain || len(gotIDs) != len(wantIDs) {
		t.Fatalf("inventory shape: optimized=(%d,%d) generated=(%d,%d)", len(gotIDs), gotRemain, len(wantIDs), wantRemain)
	}
	for index := range gotIDs {
		if gotIDs[index] != wantIDs[index] {
			t.Fatalf("id %d: optimized=%+v generated=%+v", index, gotIDs[index], wantIDs[index])
		}
	}
}

func TestDecodeChainInventoryMatchesGenerated(t *testing.T) {
	payload := chainInventoryFixture(t, 2000)
	payload = protowire.AppendTag(payload, 99, protowire.BytesType)
	payload = protowire.AppendBytes(payload, []byte("future"))
	assertChainInventoryDecodeMatchesGenerated(t, payload)
}

func TestDecodeChainInventoryDuplicateAndGroupFields(t *testing.T) {
	child := protowire.AppendTag(nil, 1, protowire.BytesType)
	child = protowire.AppendBytes(child, []byte{1, 2, 3})
	child = protowire.AppendTag(child, 1, protowire.BytesType)
	lastHash := tcommon.Hash{0xaa, 0xbb}
	child = protowire.AppendBytes(child, lastHash[:])
	child = protowire.AppendTag(child, 2, protowire.VarintType)
	child = protowire.AppendVarint(child, 7)
	child = protowire.AppendTag(child, 2, protowire.VarintType)
	child = protowire.AppendVarint(child, 9)
	payload := protowire.AppendTag(nil, 1, protowire.BytesType)
	payload = protowire.AppendBytes(payload, child)
	payload = protowire.AppendTag(payload, 2, protowire.VarintType)
	payload = protowire.AppendVarint(payload, 3)
	payload = protowire.AppendTag(payload, 2, protowire.VarintType)
	payload = protowire.AppendVarint(payload, 4)
	assertChainInventoryDecodeMatchesGenerated(t, payload)

	withGroup := append([]byte(nil), payload...)
	withGroup = protowire.AppendTag(withGroup, 100, protowire.StartGroupType)
	withGroup = protowire.AppendTag(withGroup, 1, protowire.VarintType)
	withGroup = protowire.AppendVarint(withGroup, 1)
	withGroup = protowire.AppendTag(withGroup, 100, protowire.EndGroupType)
	assertChainInventoryDecodeMatchesGenerated(t, withGroup)
}

func TestDecodeChainInventoryRejectsMalformed(t *testing.T) {
	assertChainInventoryDecodeMatchesGenerated(t, []byte{0x80})
}

func FuzzDecodeChainInventoryMatchesGenerated(f *testing.F) {
	f.Add(chainInventoryFixture(f, 3))
	f.Add([]byte(nil))
	f.Add([]byte{0x80})
	f.Fuzz(func(t *testing.T, payload []byte) {
		assertChainInventoryDecodeMatchesGenerated(t, payload)
	})
}

func BenchmarkDecodeChainInventory(b *testing.B) {
	payload := chainInventoryFixture(b, 2000)
	b.Run("Generated", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var inventory corepb.ChainInventory
			if err := proto.Unmarshal(payload, &inventory); err != nil {
				b.Fatal(err)
			}
			for _, id := range inventory.Ids {
				chainInventoryDecodeBenchmarkHash = tcommon.BytesToHash(id.Hash)
			}
			chainInventoryDecodeBenchmarkRemain = inventory.RemainNum
		}
	})
	b.Run("Contiguous", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var ok bool
			chainInventoryDecodeBenchmarkIDs, chainInventoryDecodeBenchmarkRemain, ok = decodeChainInventory(payload)
			if !ok {
				b.Fatal("decode failed")
			}
			for _, id := range chainInventoryDecodeBenchmarkIDs {
				chainInventoryDecodeBenchmarkHash = id.hash
			}
		}
	})
}

func TestNET51_DecodeChainInventoryHashLenAndLimitParity(t *testing.T) {
	validHash := tcommon.Hash{0xaa, 0xbb, 0xcc}

	// 1. Differential parity across 0-byte, 31-byte, 32-byte, 33-byte hashes and negative Number/RemainNum.
	for _, tc := range []struct {
		name    string
		hash    []byte
		num     int64
		remain  int64
		wantLen int
	}{
		{"empty_0B", nil, 1, 0, 0},
		{"short_31B", make([]byte, 31), 2, 0, 31},
		{"valid_32B", validHash[:], 3, 5, 32},
		{"long_33B", make([]byte, 33), 4, 0, 33},
		{"negative_num_and_remain", validHash[:], -1, -7, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload, err := proto.Marshal(&corepb.ChainInventory{
				Ids:       []*corepb.ChainInventory_BlockId{{Hash: tc.hash, Number: tc.num}},
				RemainNum: tc.remain,
			})
			if err != nil {
				t.Fatal(err)
			}
			assertChainInventoryDecodeMatchesGenerated(t, payload)
			gotIDs, gotRemain, ok := decodeChainInventory(payload)
			if !ok || len(gotIDs) != 1 || gotIDs[0].hashLen != tc.wantLen || gotIDs[0].number != tc.num || gotRemain != tc.remain {
				t.Fatalf("decode(%s) = (%+v, %d, %v), want hashLen=%d num=%d remain=%d", tc.name, gotIDs, gotRemain, ok, tc.wantLen, tc.num, tc.remain)
			}
		})
	}

	// 2. Duplicate field 1 last-value-wins: 32B then 31B -> hashLen=31 (rejected by HandleChainInventory!).
	{
		child := protowire.AppendTag(nil, 1, protowire.BytesType)
		child = protowire.AppendBytes(child, validHash[:])
		child = protowire.AppendTag(child, 1, protowire.BytesType)
		child = protowire.AppendBytes(child, make([]byte, 31))
		child = protowire.AppendTag(child, 2, protowire.VarintType)
		child = protowire.AppendVarint(child, 10)
		payload := protowire.AppendTag(nil, 1, protowire.BytesType)
		payload = protowire.AppendBytes(payload, child)
		assertChainInventoryDecodeMatchesGenerated(t, payload)
		gotIDs, _, ok := decodeChainInventory(payload)
		if !ok || len(gotIDs) != 1 || gotIDs[0].hashLen != 31 {
			t.Fatalf("dup field 1 (32B->31B) = %+v ok=%v, want hashLen=31", gotIDs, ok)
		}
	}

	// 3. Duplicate field 1 last-value-wins: 32B then 0B -> hashLen=0.
	{
		child := protowire.AppendTag(nil, 1, protowire.BytesType)
		child = protowire.AppendBytes(child, validHash[:])
		child = protowire.AppendTag(child, 1, protowire.BytesType)
		child = protowire.AppendBytes(child, nil)
		payload := protowire.AppendTag(nil, 1, protowire.BytesType)
		payload = protowire.AppendBytes(payload, child)
		assertChainInventoryDecodeMatchesGenerated(t, payload)
		gotIDs, _, ok := decodeChainInventory(payload)
		if !ok || len(gotIDs) != 1 || gotIDs[0].hashLen != 0 {
			t.Fatalf("dup field 1 (32B->0B) = %+v ok=%v, want hashLen=0", gotIDs, ok)
		}
	}

	// 4. Oversized inventory (> maxChainInventorySize+1) must be rejected before slice allocation.
	oversized := chainInventoryFixture(t, maxChainInventorySize+2)
	if ids, _, ok := decodeChainInventory(oversized); ok || ids != nil {
		t.Fatalf("oversized inventory (%d IDs) unexpectedly accepted", maxChainInventorySize+2)
	}
	allocs := testing.AllocsPerRun(10, func() {
		_, _, _ = decodeChainInventory(oversized)
	})
	if allocs > 0 {
		t.Fatalf("oversized inventory rejection allocated %.1f allocs/op, want 0", allocs)
	}

	// 5. End-to-end HandleChainInventory strictly rejects 0B, 31B, 33B hashes with BAD_PROTOCOL.
	for _, badLen := range []int{0, 31, 33} {
		bc := makeTestChain(t)
		h := NewTronHandler(bc, txpool.New(), nil)
		ss := NewSyncService(bc, h)
		h.SetSyncService(ss)
		c1, c2 := stdnet.Pipe()
		peer := p2p.NewPeer(c1, "bad-hash-len-peer:18888", false, h)
		peer.Start()
		h.mu.Lock()
		h.peers[peer.ID()] = &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 10}
		h.mu.Unlock()
		payload, _ := proto.Marshal(&corepb.ChainInventory{
			Ids: []*corepb.ChainInventory_BlockId{{Hash: make([]byte, badLen), Number: 1}},
		})
		ss.HandleChainInventory(peer, payload)
		if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_BAD_PROTOCOL {
			t.Fatalf("bad hash len %d disconnect reason = %v, want BAD_PROTOCOL", badLen, got)
		}
		peer.Stop()
		c2.Close()
		ss.Stop()
		h.Stop()
	}
}

func BenchmarkNET51_HandleChainInventory2000(b *testing.B) {
	bc := makeTestChainBench(b)
	ss := NewSyncService(bc, nil)
	defer ss.Stop()
	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	go func() {
		buf := make([]byte, 8192)
		for {
			if _, err := c2.Read(buf); err != nil {
				return
			}
		}
	}()
	peer := p2p.NewPeer(c1, "bench-inv-peer:18888", false, nil)
	peer.Start()
	defer peer.Stop()
	payload := chainInventoryFixture(b, maxChainInventorySize)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		ss.mu.Lock()
		ss.doReset()
		ss.initSessionLocked(time.Now())
		ps, _ := ss.addPeerStateLocked(peer)
		ps.chainRequested = true
		ps.chainRequestHead = 0
		ss.mu.Unlock()
		b.StartTimer()

		ss.HandleChainInventory(peer, payload)

		b.StopTimer()
		ss.mu.Lock()
		gotTip := ps.lastInventoryNum
		gotQueued := len(ps.fetchList) + ps.inflight
		ss.doReset()
		ss.mu.Unlock()
		if gotTip != maxChainInventorySize || gotQueued != maxChainInventorySize {
			b.Fatalf("HandleChainInventory did not ingest full window: tip=%d queued=%d want %d", gotTip, gotQueued, maxChainInventorySize)
		}
		b.StartTimer()
	}
}

func TestDecodeChainInventoryAndSyncSummaryReject245KiBStartGroupFlood(t *testing.T) {
	// Craft a <245 KiB wire payload containing one unknown StartGroup/EndGroup
	// pair (which routes ChainInventory to decodeChainInventoryGenerated) plus
	// 5,000 2-byte empty field-1 submessages (10 KiB << (2000+1)*128 = 256 KiB).
	var crafted []byte
	crafted = protowire.AppendTag(crafted, 100, protowire.StartGroupType)
	crafted = protowire.AppendTag(crafted, 1, protowire.VarintType)
	crafted = protowire.AppendVarint(crafted, 1)
	crafted = protowire.AppendTag(crafted, 100, protowire.EndGroupType)
	for i := 0; i < 5000; i++ {
		crafted = protowire.AppendTag(crafted, 1, protowire.BytesType)
		crafted = protowire.AppendBytes(crafted, nil)
	}
	if len(crafted) >= (maxChainInventorySize+1)*128 {
		t.Fatalf("crafted payload too large (%d bytes) to exercise sub-byte-cap bypass", len(crafted))
	}
	if ids, _, ok := decodeChainInventory(crafted); ok || ids != nil {
		t.Fatalf("decodeChainInventory accepted %d-ID StartGroup payload: ok=%v len=%d", 5000, ok, len(ids))
	}

	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	defer ss.Stop()
	if err := ss.HandleSyncBlockChain(nil, crafted); err == nil {
		t.Fatal("HandleSyncBlockChain accepted 5,000-ID sub-256KiB BlockInventory flood")
	}
}
