package discover

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
)

const (
	BucketSize = 16  // k in Kademlia
	NumBuckets = 512 // one per bit of 64-byte key space
)

// bucket holds up to BucketSize nodes at a given log-distance from local.
type bucket struct {
	entries []*Node
}

func (b *bucket) add(n *Node) {
	// Deduplicate by ID — move recently-seen node to front
	for i, e := range b.entries {
		if string(e.ID) == string(n.ID) {
			b.entries = append(b.entries[:i], b.entries[i+1:]...)
			b.entries = append([]*Node{n}, b.entries...)
			return
		}
	}
	if len(b.entries) < BucketSize {
		b.entries = append([]*Node{n}, b.entries...)
	} else {
		// Evict oldest (last entry), prepend new node to front
		b.entries = append([]*Node{n}, b.entries[:len(b.entries)-1]...)
	}
}

// Table is a Kademlia routing table.
type Table struct {
	localID []byte
	buckets [NumBuckets]*bucket
	mu      sync.Mutex
}

// NewTable creates an empty routing table for the given local node ID.
func NewTable(localID []byte) *Table {
	t := &Table{localID: localID}
	for i := range t.buckets {
		t.buckets[i] = &bucket{}
	}
	return t
}

// Add inserts a node into the appropriate bucket.
// Nodes with the same ID as localID are ignored.
func (t *Table) Add(n *Node) {
	if string(n.ID) == string(t.localID) {
		return
	}
	d := LogDist(t.localID, n.ID)
	if d >= NumBuckets {
		d = NumBuckets - 1
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buckets[d].add(n)
}

// AddOrCheck inserts n if its bucket has room or n is already present.
// When the bucket is already full, it keeps the existing entries untouched and
// returns (oldest, false) so the caller can probe the oldest node's liveness
// before deciding whether to evict it.
func (t *Table) AddOrCheck(n *Node) (evictCandidate *Node, added bool) {
	if n == nil || string(n.ID) == string(t.localID) {
		return nil, false
	}
	d := LogDist(t.localID, n.ID)
	if d >= NumBuckets {
		d = NumBuckets - 1
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.buckets[d]
	for i, e := range b.entries {
		if string(e.ID) == string(n.ID) {
			b.entries = append(b.entries[:i], b.entries[i+1:]...)
			b.entries = append([]*Node{n}, b.entries...)
			return nil, true
		}
	}
	if len(b.entries) < BucketSize {
		b.entries = append([]*Node{n}, b.entries...)
		return nil, true
	}
	return b.entries[len(b.entries)-1], false
}

// Entries returns a snapshot of all nodes currently in the routing table.
func (t *Table) Entries() []*Node {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []*Node
	for _, b := range t.buckets {
		out = append(out, b.entries...)
	}
	return out
}

type persistedNode struct {
	ID   string `json:"id"`
	IP   string `json:"ip"`
	Port int    `json:"port"`
}

// Save atomically persists the current routing table entries as JSON to path.
func (t *Table) Save(path string) error {
	if t == nil || path == "" {
		return nil
	}
	entries := t.Entries()
	records := make([]persistedNode, 0, len(entries))
	for _, n := range entries {
		if !ValidNode(n) {
			continue
		}
		records = append(records, persistedNode{
			ID:   hex.EncodeToString(n.ID),
			IP:   n.IP.String(),
			Port: n.Port,
		})
	}
	data, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// Load populates the table from a JSON snapshot saved by Save. A missing file
// is not an error and returns (0, nil).
func (t *Table) Load(path string) (int, error) {
	if t == nil || path == "" {
		return 0, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var records []persistedNode
	if err := json.Unmarshal(data, &records); err != nil {
		return 0, err
	}
	loaded := 0
	for _, rec := range records {
		id, err := hex.DecodeString(rec.ID)
		if err != nil {
			continue
		}
		ip := net.ParseIP(rec.IP)
		n := &Node{ID: id, IP: ip, Port: rec.Port}
		if !ValidNode(n) || string(n.ID) == string(t.localID) {
			continue
		}
		t.Add(n)
		loaded++
	}
	return loaded, nil
}

// Closest returns the n nodes closest to target by XOR log-distance.
func (t *Table) Closest(target []byte, n int) []*Node {
	t.mu.Lock()
	defer t.mu.Unlock()

	var result []*Node
	for _, b := range t.buckets {
		result = append(result, b.entries...)
	}
	sortByDist(result, target)
	if len(result) > n {
		result = result[:n]
	}
	return result
}

// RemoveByAddr removes all table entries matching the given IP and port.
// Returns the number of entries removed.
func (t *Table) RemoveByAddr(ip net.IP, port int) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	removed := 0
	for _, b := range t.buckets {
		j := 0
		for _, n := range b.entries {
			if n.IP.Equal(ip) && n.Port == port {
				removed++
				continue
			}
			b.entries[j] = n
			j++
		}
		b.entries = b.entries[:j]
	}
	return removed
}

// Len returns the total number of nodes in the table.
func (t *Table) Len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for _, b := range t.buckets {
		total += len(b.entries)
	}
	return total
}

// xorCmp returns -1 if XOR(target, a) < XOR(target, b), 0 if equal, 1 if greater,
// comparing the raw byte-by-byte XOR distance in the standard big-endian sense.
func xorCmp(target, a, b []byte) int {
	n := len(target)
	if len(a) < n {
		n = len(a)
	}
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		xa := target[i] ^ a[i]
		xb := target[i] ^ b[i]
		if xa < xb {
			return -1
		}
		if xa > xb {
			return 1
		}
	}
	return 0
}

// sortByDist sorts nodes by raw XOR distance to target (ascending) using insertion sort.
// Raw XOR is strictly finer than LogDist: two nodes with the same log-distance can still
// differ by up to 2^N in actual distance, so LogDist-based ordering yields suboptimal Closest() results.
func sortByDist(nodes []*Node, target []byte) {
	for i := 1; i < len(nodes); i++ {
		for j := i; j > 0; j-- {
			if xorCmp(target, nodes[j].ID, nodes[j-1].ID) < 0 {
				nodes[j], nodes[j-1] = nodes[j-1], nodes[j]
			} else {
				break
			}
		}
	}
}
