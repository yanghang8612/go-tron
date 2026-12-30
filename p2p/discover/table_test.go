package discover

import (
	"bytes"
	"crypto/rand"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func randID() []byte {
	id := make([]byte, 64)
	rand.Read(id) //nolint:errcheck
	return id
}

func TestTableAddAndClosest(t *testing.T) {
	localID := randID()
	table := NewTable(localID)

	// Add 20 nodes
	for i := 0; i < 20; i++ {
		table.Add(&Node{ID: randID(), Port: 18888})
	}

	// Closest to local should return up to 16
	closest := table.Closest(localID, 16)
	if len(closest) == 0 {
		t.Fatal("expected some nodes in routing table")
	}
	if len(closest) > 16 {
		t.Fatalf("expected at most 16 nodes, got %d", len(closest))
	}
}

func TestTableEviction(t *testing.T) {
	localID := make([]byte, 64) // all-zero local ID
	table := NewTable(localID)

	// Fill one bucket: all IDs differ only in the last byte — they land in the same bucket
	baseID := make([]byte, 64)
	baseID[0] = 0xFF // far from local (max distance bucket)
	for i := 0; i < 20; i++ {
		id := make([]byte, 64)
		copy(id, baseID)
		id[63] = byte(i)
		table.Add(&Node{ID: id, Port: 18888})
	}

	// Bucket must cap at BucketSize (16)
	closest := table.Closest(baseID, 20)
	if len(closest) > BucketSize {
		t.Fatalf("bucket overflow: %d > %d", len(closest), BucketSize)
	}
}

func TestTableIgnoresLocalID(t *testing.T) {
	localID := randID()
	table := NewTable(localID)
	// Adding local ID should be silently ignored
	table.Add(&Node{ID: localID, Port: 18888})
	if table.Len() != 0 {
		t.Fatalf("expected 0 nodes, got %d", table.Len())
	}
}

func TestTableDeduplication(t *testing.T) {
	localID := randID()
	table := NewTable(localID)
	id := randID()

	// Add same node twice
	table.Add(&Node{ID: id, Port: 18888})
	table.Add(&Node{ID: id, Port: 18888})
	if table.Len() != 1 {
		t.Fatalf("expected 1 node after dedup, got %d", table.Len())
	}
}

func TestClosestXOROrdering(t *testing.T) {
	localID := make([]byte, 64)
	table := NewTable(localID)

	// Construct two nodes with the same LogDist but different XOR distances.
	// Both have first byte 0x80 (LogDist == 511 from local), differ in last byte.
	nodeFar := &Node{ID: append(append([]byte{}, 0x80), bytes.Repeat([]byte{0xFF}, 63)...), Port: 1}
	nodeNear := &Node{ID: append(append([]byte{}, 0x80), bytes.Repeat([]byte{0x00}, 63)...), Port: 2}
	table.Add(nodeFar)
	table.Add(nodeNear)

	// Target = all zeros except first byte 0x80, last byte 0x00 — closer to nodeNear in raw XOR.
	target := make([]byte, 64)
	target[0] = 0x80
	closest := table.Closest(target, 2)
	if len(closest) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(closest))
	}
	if closest[0].Port != nodeNear.Port {
		t.Fatalf("expected nearest node first; got port %d, want %d", closest[0].Port, nodeNear.Port)
	}
}

func TestTableLen(t *testing.T) {
	localID := randID()
	table := NewTable(localID)
	for i := 0; i < 10; i++ {
		table.Add(&Node{ID: randID(), Port: 18888})
	}
	if table.Len() != 10 {
		t.Fatalf("expected 10 nodes, got %d", table.Len())
	}
}

func TestTableRemoveByAddr(t *testing.T) {
	localID := randID()
	table := NewTable(localID)

	ip := net.IPv4(192, 168, 1, 1)
	port := 18888

	node := &Node{ID: randID(), IP: ip, Port: port}
	table.Add(node)

	if table.Len() != 1 {
		t.Fatalf("expected 1 node, got %d", table.Len())
	}

	removed := table.RemoveByAddr(ip, port)
	if removed != 1 {
		t.Fatalf("expected 1 removed, got %d", removed)
	}
	if table.Len() != 0 {
		t.Fatalf("expected 0 nodes after removal, got %d", table.Len())
	}
}

func TestTableRemoveByAddrUnknown(t *testing.T) {
	localID := randID()
	table := NewTable(localID)
	table.Add(&Node{ID: randID(), IP: net.IPv4(10, 0, 0, 1), Port: 1234})

	// Remove a different address — should remove nothing
	removed := table.RemoveByAddr(net.IPv4(10, 0, 0, 2), 1234)
	if removed != 0 {
		t.Fatalf("expected 0 removed, got %d", removed)
	}
	if table.Len() != 1 {
		t.Fatalf("expected 1 node still present, got %d", table.Len())
	}
}

func TestTableSaveAndLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nodes.json")

	localID := randID()
	table := NewTable(localID)
	if count, err := table.Load(path); err != nil || count != 0 {
		t.Fatalf("Load(missing) = (%d, %v), want (0, nil)", count, err)
	}

	n4 := &Node{ID: randID(), IP: net.IPv4(198, 51, 100, 10), Port: 18888}
	n6 := &Node{ID: randID(), IP: net.ParseIP("2001:db8::1"), Port: 18889}
	table.Add(n4)
	table.Add(n6)

	if err := table.Save(path); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("saved file missing: %v", err)
	}

	reloaded := NewTable(localID)
	count, err := reloaded.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if count != 2 || reloaded.Len() != 2 {
		t.Fatalf("Load returned (%d, len=%d), want (2, 2)", count, reloaded.Len())
	}

	// Verify dual-stack IPv6 preservation on Save/Load and separate buckets for LogDist 511 vs 512.
	ds := &Node{ID: randID(), IP: net.IPv4(198, 51, 100, 11), IPv6: net.ParseIP("2001:db8::77"), Port: 18890}
	table.Add(ds)
	if err := table.Save(path); err != nil {
		t.Fatalf("Save dual-stack: %v", err)
	}
	reloaded2 := NewTable(localID)
	if _, err := reloaded2.Load(path); err != nil {
		t.Fatalf("Load dual-stack: %v", err)
	}
	var foundDS *Node
	for _, e := range reloaded2.Entries() {
		if bytes.Equal(e.ID, ds.ID) {
			foundDS = e
			break
		}
	}
	if foundDS == nil || foundDS.IPv6 == nil || !foundDS.IPv6.Equal(ds.IPv6) {
		t.Fatalf("dual-stack IPv6 not preserved across Save/Load: %+v", foundDS)
	}

	id511 := make([]byte, NodeIDLen)
	id511[0] = 0x40 // LogDist == 511 -> bucket 15
	id512 := make([]byte, NodeIDLen)
	id512[0] = 0x80 // LogDist == 512 -> bucket 16
	if bucketIndex(make([]byte, NodeIDLen), id511) != 15 || bucketIndex(make([]byte, NodeIDLen), id512) != 16 {
		t.Fatalf("bucketIndex mismatch: d511=%d d512=%d",
			bucketIndex(make([]byte, NodeIDLen), id511),
			bucketIndex(make([]byte, NodeIDLen), id512))
	}
}

func TestTableJavaBinsDistanceAndIPRefresh(t *testing.T) {
	local := make([]byte, NodeIDLen)
	table := NewTable(local)
	for i := 0; i < 17; i++ {
		id := make([]byte, NodeIDLen)
		id[i/8] = 0x80 >> (i % 8)
		if got := bucketIndex(local, id); got != 16-i {
			t.Fatalf("leading zeros=%d bin=%d", i, got)
		}
		ip := net.ParseIP("2001:db8:1::1")
		ip[15] = byte(i + 1)
		if _, ok := table.AddOrCheck(&Node{ID: id, IP: ip, Port: 18888}); ok != (i < maxTablePerIP) {
			t.Fatalf("table admission at %d", i)
		}
	}
	entries := table.Entries()
	prev := entries[0]
	n := &Node{ID: randID(), IP: net.ParseIP("2001:db8:2::1"), Port: 18889}
	table.Add(n)
	if _, ok := table.AddOrCheck(&Node{ID: n.ID, IP: prev.IP, Port: 18889}); ok {
		t.Fatal("ID migration bypassed table cap")
	}
	if _, ok := table.AddOrCheck(prev); !ok {
		t.Fatal("refresh counted against itself")
	}
	// Equal log distances preserve table order, even if raw XOR differs.
	table = NewTable(local)
	for _, b := range []byte{0x81, 0x82} {
		table.Add(&Node{ID: bytes.Repeat([]byte{b}, NodeIDLen)})
	}
	if table.Closest(local, 1)[0].ID[0] != 0x82 {
		t.Fatal("log distance tie reordered by raw XOR")
	}
}
