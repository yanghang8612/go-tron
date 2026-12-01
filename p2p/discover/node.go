package discover

import (
	"crypto/rand"
	"math/bits"
	"net"
	"time"

	discoverpb "github.com/tronprotocol/go-tron/proto/core"
)

// NodeIDLen is java-tron libp2p's Constant.NODE_ID_LEN.
const NodeIDLen = 64

// Node represents a discovered TRON peer.
type Node struct {
	ID   []byte // 64 random bytes (not a cryptographic key)
	IP   net.IP
	IPv6 net.IP
	Port int
	RTT  time.Duration // last measured Pong RTT (local only, not on wire)
}

// GenerateNodeID returns 64 random bytes from crypto/rand, for use as a TRON
// node ID. Matches libp2p NetUtil.getNodeId().
func GenerateNodeID() []byte {
	id := make([]byte, NodeIDLen)
	if _, err := rand.Read(id); err != nil {
		panic(err) // crypto/rand should not fail
	}
	return id
}

// Endpoint builds a proto Endpoint for this node.
// The Address/AddressIpv6 fields hold ASCII string bytes — matches libp2p
// KadMessage.getEndpointFromNode which does ByteArray.fromString(host).
func (n *Node) Endpoint() *discoverpb.Endpoint {
	ep := &discoverpb.Endpoint{NodeId: n.ID, Port: int32(n.Port)}
	if n.IP != nil {
		if ip4 := n.IP.To4(); ip4 != nil {
			ep.Address = []byte(ip4.String())
		} else {
			ep.AddressIpv6 = []byte(n.IP.String())
		}
	}
	if n.IPv6 != nil && n.IPv6.To4() == nil && len(ep.AddressIpv6) == 0 {
		ep.AddressIpv6 = []byte(n.IPv6.String())
	}
	return ep
}

// EndpointToNode converts a proto Endpoint back to a Node.
// Parses the ASCII string addresses back into net.IP fields. Returns nil if ep is nil.
func EndpointToNode(ep *discoverpb.Endpoint) *Node {
	if ep == nil {
		return nil
	}
	n := &Node{ID: ep.NodeId, Port: int(ep.Port)}
	if len(ep.Address) > 0 {
		if ip := net.ParseIP(string(ep.Address)); ip != nil && !ip.IsUnspecified() {
			n.IP = ip
		}
	}
	if len(ep.AddressIpv6) > 0 {
		if v6 := net.ParseIP(string(ep.AddressIpv6)); v6 != nil && v6.To4() == nil && !v6.IsUnspecified() {
			n.IPv6 = v6
			if n.IP == nil {
				n.IP = v6
			}
		}
	}
	return n
}

// PreferIP selects the peer's IPv6 address when enableIPv6 is true and IPv6 is
// present, otherwise returning the primary IP (IPv4 or fallback).
func (n *Node) PreferIP(enableIPv6 bool) net.IP {
	if n == nil {
		return nil
	}
	if enableIPv6 && n.IPv6 != nil && !n.IPv6.IsUnspecified() {
		return n.IPv6
	}
	if n.IP != nil && !n.IP.IsUnspecified() {
		return n.IP
	}
	return n.IPv6
}

// ValidNode reports whether n has a 64-byte node ID, a non-unspecified/non-multicast
// IPv4 or IPv6 address, and a valid UDP/TCP port (matching libp2p NetUtil.validNode).
func ValidNode(n *Node) bool {
	if n == nil || len(n.ID) != NodeIDLen {
		return false
	}
	hasV4 := n.IP != nil && !n.IP.IsUnspecified() && !n.IP.IsMulticast()
	hasV6 := n.IPv6 != nil && !n.IPv6.IsUnspecified() && !n.IPv6.IsMulticast()
	if !hasV4 && !hasV6 {
		return false
	}
	return n.Port > 0 && n.Port <= 65535
}

// LogDist returns the XOR log-distance between two 64-byte node IDs.
// Used for bucket selection only — does not affect wire compatibility.
func LogDist(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		x := a[i] ^ b[i]
		if x != 0 {
			return (n-i-1)*8 + bits.Len8(x)
		}
	}
	return 0
}
