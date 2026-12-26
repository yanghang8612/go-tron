package discover

import (
	"crypto/rand"
	"math/bits"
	"net"
	"net/netip"
	"strings"
	"time"

	discoverpb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	// MaxIPv4AddressLength matches libp2p NetUtil.MAX_IPV4_ADDRESS_LENGTH.
	MaxIPv4AddressLength = 15
	// MaxIPv6AddressLength matches libp2p NetUtil.MAX_IPV6_ADDRESS_LENGTH.
	MaxIPv6AddressLength = 45
)

func isValidIPv4Bytes(ipv4 []byte) bool {
	if len(ipv4) == 0 || len(ipv4) > MaxIPv4AddressLength {
		return false
	}
	addr, err := netip.ParseAddr(string(ipv4))
	return err == nil && addr.Is4() && !addr.IsUnspecified() && !addr.IsMulticast() && addr.As4()[0] != 0
}

func isValidIPv6Bytes(ipv6 []byte) bool {
	if len(ipv6) == 0 || len(ipv6) > MaxIPv6AddressLength {
		return false
	}
	s := string(ipv6)
	if strings.ContainsRune(s, '%') {
		return false
	}
	addr, err := netip.ParseAddr(s)
	return err == nil && addr.Is6() && !addr.Is4In6() && !addr.IsUnspecified() && !addr.IsMulticast()
}

// ValidAddressFields validates raw IPv4/IPv6 byte bounds and IPv6 syntax before
// constructing a Node (matching libp2p 2.3.0 NetUtil.validAddressFields).
// Matches java-tron Node.java: an invalid/unspecified IPv4 such as "0.0.0.0" is
// ignored when a valid IPv6 address is present.
func ValidAddressFields(ipv4, ipv6 []byte) bool {
	if len(ipv4) > MaxIPv4AddressLength || len(ipv6) > MaxIPv6AddressLength {
		return false
	}
	if len(ipv6) > 0 && !isValidIPv6Bytes(ipv6) {
		return false
	}
	return true
}

// ValidEndpoint validates raw address bounds, node ID length, and port range
// before converting an Endpoint into a Node.
func ValidEndpoint(ep *discoverpb.Endpoint) bool {
	if ep == nil || len(ep.NodeId) != NodeIDLen || ep.Port <= 0 || ep.Port > 65535 {
		return false
	}
	if !ValidAddressFields(ep.Address, ep.AddressIpv6) {
		return false
	}
	return isValidIPv4Bytes(ep.Address) || isValidIPv6Bytes(ep.AddressIpv6)
}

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
// Parses the ASCII string addresses back into net.IP fields. Returns nil if ep is nil
// or carries oversized/malformed address fields.
func EndpointToNode(ep *discoverpb.Endpoint) *Node {
	if ep == nil || !ValidAddressFields(ep.Address, ep.AddressIpv6) {
		return nil
	}
	n := &Node{ID: ep.NodeId, Port: int(ep.Port)}
	if len(ep.Address) > 0 {
		if addr, err := netip.ParseAddr(string(ep.Address)); err == nil && addr.Is4() && !addr.IsUnspecified() {
			ip4 := addr.As4()
			n.IP = net.IPv4(ip4[0], ip4[1], ip4[2], ip4[3])
		}
	}
	if len(ep.AddressIpv6) > 0 {
		if addr, err := netip.ParseAddr(string(ep.AddressIpv6)); err == nil && addr.Is6() && !addr.Is4In6() && !addr.IsUnspecified() {
			ip16 := addr.As16()
			v6 := make(net.IP, net.IPv6len)
			copy(v6, ip16[:])
			n.IPv6 = v6
			if n.IP == nil {
				n.IP = v6
			}
		}
	}
	return n
}

// PreferIP selects the peer's preferred IP address, preferring IPv4 whenever
// present and falling back to IPv6 only when enableIPv6 is true (matching
// java-tron Node.getPreferInetSocketAddress). When enableIPv6 is false,
// IPv6-only nodes return nil.
func (n *Node) PreferIP(enableIPv6 bool) net.IP {
	if n == nil {
		return nil
	}
	if n.IP != nil && !n.IP.IsUnspecified() && n.IP.To4() != nil {
		return n.IP
	}
	if !enableIPv6 {
		return nil
	}
	if n.IPv6 != nil && !n.IPv6.IsUnspecified() {
		return n.IPv6
	}
	if n.IP != nil && !n.IP.IsUnspecified() {
		return n.IP
	}
	return nil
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
