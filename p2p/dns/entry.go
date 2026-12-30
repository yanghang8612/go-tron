package dns

import (
	"crypto/ecdsa"
	"encoding/base32"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	// Prefixes matching org.tron.p2p.dns.tree.Entry.
	RootPrefix   = "tree-root-v1:"
	LinkPrefix   = "tree://"
	BranchPrefix = "tree-branch:"
	NodesPrefix  = "nodes:"

	hashTruncateLen    = 26
	maxBranchChildren  = 256
	maxNodesEntryBytes = 8192
	maxNodesPerEntry   = 128
)

var b32NoPad = base32.StdEncoding.WithPadding(base32.NoPadding)

// Entry represents a decoded TRON EIP-1459 DNS tree node entry.
type Entry interface {
	isEntry()
}

// LinkEntry represents a `tree://<base32-pubkey>@<domain>` link reference.
type LinkEntry struct {
	URL    string
	Domain string
	PubKey *ecdsa.PublicKey
}

func (*LinkEntry) isEntry() {}

// RootEntry represents a signed `tree-root-v1:...` DNS root record.
type RootEntry struct {
	ERoot     string
	LRoot     string
	Seq       int32
	Signature []byte
}

// BranchEntry represents a `tree-branch:<h1,h2,...>` intermediate node.
type BranchEntry struct {
	Children []string
}

func (*BranchEntry) isEntry() {}

// DNSNode represents a discovered node decoded from a `nodes:` leaf record.
type DNSNode struct {
	ID   []byte
	IPv4 string
	IPv6 string
	Port int
}

// Addr formats the node as host:port when local IPv4 is available, preferring
// IPv4 whenever present and falling back to IPv6 when enableIPv6 is true
// (matching java-tron Node.getPreferInetSocketAddress). When enableIPv6 is
// false, IPv6-only nodes yield "".
func (n DNSNode) Addr(enableIPv6 bool) string {
	return n.AddrForFamilies(true, enableIPv6)
}

// AddrForFamilies formats the node as host:port for the locally enabled address
// families, preferring IPv4 whenever both local IPv4 (enableIPv4) and n.IPv4
// are present, and otherwise selecting IPv6 when both enableIPv6 and n.IPv6 are
// present (matching java-tron Node.getPreferInetSocketAddress & DnsManager).
func (n DNSNode) AddrForFamilies(enableIPv4, enableIPv6 bool) string {
	if n.Port <= 0 || n.Port > 65535 {
		return ""
	}
	var host string
	if enableIPv4 && n.IPv4 != "" {
		host = n.IPv4
	} else if enableIPv6 && n.IPv6 != "" {
		host = n.IPv6
	}
	if host == "" {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(n.Port))
}

func isPublicDNSIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		ip = ip4
		if ip.Equal(net.IPv4bcast) {
			return false
		}
	}
	return !ip.IsUnspecified() &&
		!ip.IsLoopback() &&
		!ip.IsLinkLocalUnicast() &&
		!ip.IsLinkLocalMulticast() &&
		!ip.IsMulticast() &&
		!ip.IsPrivate()
}

// NodesEntry represents a `nodes:<base64url-endpoints>` leaf record.
type NodesEntry struct {
	Represent string
	Nodes     []DNSNode
}

func (*NodesEntry) isEntry() {}

// EntryHash computes the 26-char unpadded Base32 Keccak-256 hash prefix of an
// entry's serialized DNS TXT representation (matching Algorithm.encode32AndTruncate).
func EntryHash(content string) string {
	sum := ethcrypto.Keccak256([]byte(content))
	enc := b32NoPad.EncodeToString(sum[:16])
	if len(enc) > hashTruncateLen {
		return enc[:hashTruncateLen]
	}
	return enc
}

// IsValidHash checks whether s is a valid 26-char unpadded Base32 subtree hash.
func IsValidHash(s string) bool {
	if len(s) != hashTruncateLen || strings.ContainsAny(s, "\r\n") {
		return false
	}
	padded := s + strings.Repeat("=", (8-len(s)%8)%8)
	_, err := base32.StdEncoding.DecodeString(padded)
	return err == nil
}

func decodeBase64URL(s string) ([]byte, error) {
	s = strings.TrimRight(strings.TrimSpace(s), "=")
	return base64.RawURLEncoding.DecodeString(s)
}

func decodeBase32(s string) ([]byte, error) {
	s = strings.TrimRight(strings.TrimSpace(s), "=")
	return b32NoPad.DecodeString(strings.ToUpper(s))
}

// ParseLinkEntry parses `tree://<base32-compressed-secp256k1-pubkey>@<domain>`.
func ParseLinkEntry(treeURL string) (*LinkEntry, error) {
	if !strings.HasPrefix(treeURL, LinkPrefix) {
		return nil, fmt.Errorf("dns: scheme url must start with %q", LinkPrefix)
	}
	rest := strings.TrimPrefix(treeURL, LinkPrefix)
	parts := strings.Split(rest, "@")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return nil, fmt.Errorf("dns: invalid tree url %q", treeURL)
	}
	pubBytes, err := decodeBase32(parts[0])
	if err != nil {
		return nil, fmt.Errorf("dns: decode base32 pubkey: %w", err)
	}
	pub, err := ethcrypto.DecompressPubkey(pubBytes)
	if err != nil {
		return nil, fmt.Errorf("dns: decompress pubkey: %w", err)
	}
	return &LinkEntry{
		URL:    treeURL,
		Domain: parts[1],
		PubKey: pub,
	}, nil
}

// ParseRootEntry parses and verifies a `tree-root-v1:` TXT record against expectedPub.
func ParseRootEntry(txt string, expectedPub *ecdsa.PublicKey) (*RootEntry, error) {
	if !strings.HasPrefix(txt, RootPrefix) {
		return nil, errors.New("dns: missing tree-root-v1 prefix")
	}
	raw, err := decodeBase64URL(strings.TrimPrefix(txt, RootPrefix))
	if err != nil {
		return nil, fmt.Errorf("dns: decode root base64url: %w", err)
	}
	var sigFieldBytes []byte
	var eRoot, lRoot string
	var seq int32
	// Discover.TreeRoot has no generated Go type. Merge each occurrence
	// into the same fields as protobuf does for singular submessages.
	// Parse chunks separately so a truncated field cannot cross a boundary.
	mergeRoot := func(tr []byte) error {
		for len(tr) > 0 {
			num, typ, n := protowire.ConsumeTag(tr)
			if n < 0 {
				return protowire.ParseError(n)
			}
			tr = tr[n:]
			switch {
			case num == 1 && typ == protowire.BytesType:
				v, m := protowire.ConsumeBytes(tr)
				if m < 0 {
					return protowire.ParseError(m)
				}
				eRoot = string(v)
				tr = tr[m:]
			case num == 2 && typ == protowire.BytesType:
				v, m := protowire.ConsumeBytes(tr)
				if m < 0 {
					return protowire.ParseError(m)
				}
				lRoot = string(v)
				tr = tr[m:]
			case num == 3 && typ == protowire.VarintType:
				v, m := protowire.ConsumeVarint(tr)
				if m < 0 {
					return protowire.ParseError(m)
				}
				seq = int32(v)
				tr = tr[m:]
			default:
				m := protowire.ConsumeFieldValue(num, typ, tr)
				if m < 0 {
					return protowire.ParseError(m)
				}
				tr = tr[m:]
			}
		}

		return nil
	}
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			v, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			if err := mergeRoot(v); err != nil {
				return nil, err
			}
			raw = raw[m:]
		case num == 2 && typ == protowire.BytesType:
			v, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			sigFieldBytes = v
			raw = raw[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
		}
	}

	if seq < 0 {
		return nil, errors.New("dns: negative root sequence")
	}

	sig, err := decodeBase64URL(string(sigFieldBytes))
	if err != nil || len(sig) != 65 {
		return nil, fmt.Errorf("dns: invalid root signature (len=%d err=%v)", len(sig), err)
	}
	if !IsValidHash(eRoot) || !IsValidHash(lRoot) {
		return nil, fmt.Errorf("dns: invalid root child hashes eroot=%q lroot=%q", eRoot, lRoot)
	}

	if expectedPub != nil {
		// Mirror Java TreeRoot.toString() (protobuf TextFormat).
		var msg strings.Builder
		if eRoot != "" {
			fmt.Fprintf(&msg, "eRoot: %q\n", eRoot)
		}
		if lRoot != "" {
			fmt.Fprintf(&msg, "lRoot: %q\n", lRoot)
		}
		if seq != 0 {
			fmt.Fprintf(&msg, "seq: %d\n", seq)
		}
		digest := ethcrypto.Keccak256([]byte(msg.String()))
		var norm [65]byte
		copy(norm[:], sig)
		if norm[64] >= 27 {
			norm[64] -= 27
		}
		recovered, err := ethcrypto.SigToPub(digest, norm[:])
		if err != nil {
			return nil, fmt.Errorf("dns: recover root signature: %w", err)
		}
		if recovered.X.Cmp(expectedPub.X) != 0 || recovered.Y.Cmp(expectedPub.Y) != 0 {
			return nil, errors.New("dns: root signature pubkey mismatch")
		}
	}

	return &RootEntry{
		ERoot:     eRoot,
		LRoot:     lRoot,
		Seq:       seq,
		Signature: sig,
	}, nil
}

// ParseBranchEntry parses a `tree-branch:...` TXT record.
func ParseBranchEntry(txt string) (*BranchEntry, error) {
	if !strings.HasPrefix(txt, BranchPrefix) {
		return nil, errors.New("dns: missing tree-branch prefix")
	}
	content := strings.TrimPrefix(txt, BranchPrefix)
	if content == "" {
		return &BranchEntry{}, nil
	}
	parts := strings.Split(content, ",")
	children := make([]string, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		if !IsValidHash(p) {
			return nil, fmt.Errorf("dns: invalid branch child hash %q", p)
		}
		children = append(children, p)
		if len(children) > maxBranchChildren {
			return nil, fmt.Errorf("dns: branch children exceed max %d", maxBranchChildren)
		}
	}
	return &BranchEntry{Children: children}, nil
}

// ParseNodesEntry parses a `nodes:...` TXT record into DNSNodes.
func ParseNodesEntry(txt string) (*NodesEntry, error) {
	if len(txt) > maxNodesEntryBytes {
		return nil, errors.New("dns: oversized nodes entry")
	}
	if !strings.HasPrefix(txt, NodesPrefix) {
		return nil, errors.New("dns: missing nodes prefix")
	}
	content := strings.ReplaceAll(strings.TrimPrefix(txt, NodesPrefix), `"`, "")
	raw, err := decodeBase64URL(content)
	if err != nil {
		return nil, fmt.Errorf("dns: decode nodes base64url: %w", err)
	}
	var nodes []DNSNode
	count := 0
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		raw = raw[n:]
		if num == 1 && typ == protowire.BytesType {
			// Count wire endpoints, including those filtered by address policy.
			count++
			if count > maxNodesPerEntry {
				return nil, errors.New("dns: too many endpoints in nodes entry")
			}
			epBytes, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			var ep corepb.Endpoint
			if err := proto.Unmarshal(epBytes, &ep); err != nil {
				return nil, fmt.Errorf("dns: unmarshal endpoint: %w", err)
			}
			var ipv4, ipv6 string
			if ip4 := net.ParseIP(strings.TrimSpace(string(ep.GetAddress()))); ip4 != nil {
				if v4 := ip4.To4(); v4 != nil && isPublicDNSIP(v4) {
					ipv4 = v4.String()
				}
			}
			if ip6 := net.ParseIP(strings.TrimSpace(string(ep.GetAddressIpv6()))); ip6 != nil && ip6.To4() == nil && isPublicDNSIP(ip6) {
				ipv6 = ip6.String()
			}
			dn := DNSNode{
				ID:   append([]byte(nil), ep.GetNodeId()...),
				IPv4: ipv4,
				IPv6: ipv6,
				Port: int(ep.GetPort()),
			}
			if dn.Port > 0 && dn.Port <= 65535 && (dn.IPv4 != "" || dn.IPv6 != "") {
				nodes = append(nodes, dn)
			}
		} else {
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
		}
	}
	return &NodesEntry{
		Represent: txt,
		Nodes:     nodes,
	}, nil
}
