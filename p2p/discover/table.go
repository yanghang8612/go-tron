package discover

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	BucketSize     = 16 // k in Kademlia
	NumBuckets     = 17 // java-tron KademliaOptions.BINS
	maxBucketPerIP = 2  // non-loopback Sybil IP / IPv6 /64 cap per bucket
	maxTablePerIP  = 16 // non-loopback Sybil IP / IPv6 /64 cap across routing table
)

func nodeIPScopeKey(n *Node) string {
	if n == nil {
		return ""
	}
	ip := n.PreferIP(true)
	if ip == nil || ip.IsUnspecified() || ip.IsLoopback() {
		return ""
	}
	if ip4 := ip.To4(); ip4 != nil {
		return ip4.String()
	}
	if len(ip) == net.IPv6len {
		return ip.Mask(net.CIDRMask(64, 128)).String()
	}
	return ip.String()
}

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

// Table uses Java's log-distance bins. Keep NodeID as the refresh key so
// distinct verified ports on one host can coexist within both IP caps.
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

func bucketIndex(localID, id []byte) int {
	// NodeEntry.distance starts at BINS and subtracts the leading
	// zero bits of the XOR. NodeTable folds the near tail into bin 0.
	leading := 8*min(len(localID), len(id)) - LogDist(localID, id)
	return max(0, NumBuckets-1-leading)
}

func (t *Table) exceedsIPCapLocked(idx int, n *Node) bool {
	scope := nodeIPScopeKey(n)
	if scope == "" {
		return false
	}
	// Refreshes may change addresses. Exclude the old entry from both
	// counts, but still check the new address against every other ID.
	bucketCnt, totalCnt := 0, 0
	for i, b := range t.buckets {
		for _, e := range b.entries {
			if string(e.ID) == string(n.ID) || nodeIPScopeKey(e) != scope {
				continue
			}
			totalCnt++
			if i == idx {
				bucketCnt++
			}
			if bucketCnt >= maxBucketPerIP || totalCnt >= maxTablePerIP {
				return true
			}
		}
	}
	return false
}

// Add inserts a node into the appropriate bucket.
// Nodes with the same ID as localID are ignored.
func (t *Table) Add(n *Node) {
	if n == nil || string(n.ID) == string(t.localID) {
		return
	}
	idx := bucketIndex(t.localID, n.ID)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.exceedsIPCapLocked(idx, n) {
		return
	}
	t.buckets[idx].add(n)
}

// AddOrCheck inserts n if its bucket has room or n is already present.
// When the bucket is already full, it keeps the existing entries untouched and
// returns (oldest, false) so the caller can probe the oldest node's liveness
// before deciding whether to evict it.
func (t *Table) AddOrCheck(n *Node) (evictCandidate *Node, added bool) {
	if n == nil || string(n.ID) == string(t.localID) {
		return nil, false
	}
	idx := bucketIndex(t.localID, n.ID)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.exceedsIPCapLocked(idx, n) {
		return nil, false
	}
	b := t.buckets[idx]
	for _, e := range b.entries {
		if string(e.ID) == string(n.ID) {
			b.add(n)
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
	IP   string `json:"ip,omitempty"`
	IPv6 string `json:"ipv6,omitempty"`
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
		var ipStr, v6Str string
		if n.IP != nil && !n.IP.IsUnspecified() {
			ipStr = n.IP.String()
		}
		if n.IPv6 != nil && n.IPv6.To4() == nil && !n.IPv6.IsUnspecified() {
			v6Str = n.IPv6.String()
		}
		records = append(records, persistedNode{
			ID:   hex.EncodeToString(n.ID),
			IP:   ipStr,
			IPv6: v6Str,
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
	return t.load(path, false)
}

func (t *Table) load(path string, observedOnly bool) (int, error) {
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
		v6 := net.ParseIP(rec.IPv6)
		if v6 != nil && v6.To4() != nil {
			v6 = nil
		}
		// Old service snapshots may contain a claimed secondary address
		// with no indication which one actually answered. Relearn those
		// peers through discovery. General Table.Load retains both fields.
		if observedOnly && ip != nil && v6 != nil && !ip.Equal(v6) {
			continue
		}
		if ip == nil && v6 != nil {
			ip = v6
		}
		n := &Node{ID: id, IP: ip, IPv6: v6, Port: rec.Port}
		if !ValidNode(n) || string(n.ID) == string(t.localID) {
			continue
		}
		if _, added := t.AddOrCheck(n); added {
			loaded++
		}
	}
	return loaded, nil
}

// Closest returns the n nodes closest to target by XOR log-distance.
func (t *Table) Closest(target []byte, n int) []*Node {
	if n <= 0 {
		return nil
	}
	t.mu.Lock()
	var result []*Node
	for _, b := range t.buckets {
		result = append(result, b.entries...)
	}
	t.mu.Unlock()

	// Like DistanceComparator, nodes in the same distance class tie.
	sort.SliceStable(result, func(i, j int) bool {
		return LogDist(target, result[i].ID) < LogDist(target, result[j].ID)
	})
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
			if n.Port == port && ((n.IP != nil && n.IP.Equal(ip)) || (n.IPv6 != nil && n.IPv6.Equal(ip))) {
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
