package dns

import (
	"context"
	"crypto/ecdsa"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"sync/atomic"
	"time"
)

type mockTXTResolver map[string][]string

func (m mockTXTResolver) LookupTXT(_ context.Context, name string) ([]string, error) {
	vals, ok := m[name]
	if !ok {
		return nil, fmt.Errorf("nxdomain: %s", name)
	}
	return vals, nil
}

func makeSignedRootRecord(t *testing.T, priv *ecdsa.PrivateKey, eRoot, lRoot string, seq int32) string {
	t.Helper()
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
	sig, err := ethcrypto.Sign(ethcrypto.Keccak256([]byte(msg.String())), priv)
	if err != nil {
		t.Fatal(err)
	}
	sig[64] += 27 // libp2p Java v = 27/28

	var tr []byte
	tr = protowire.AppendTag(tr, 1, protowire.BytesType)
	tr = protowire.AppendBytes(tr, []byte(eRoot))
	tr = protowire.AppendTag(tr, 2, protowire.BytesType)
	tr = protowire.AppendBytes(tr, []byte(lRoot))
	tr = protowire.AppendTag(tr, 3, protowire.VarintType)
	tr = protowire.AppendVarint(tr, uint64(seq))

	var rootBytes []byte
	rootBytes = protowire.AppendTag(rootBytes, 1, protowire.BytesType)
	rootBytes = protowire.AppendBytes(rootBytes, tr)
	rootBytes = protowire.AppendTag(rootBytes, 2, protowire.BytesType)
	rootBytes = protowire.AppendBytes(rootBytes, []byte(base64.RawURLEncoding.EncodeToString(sig)))
	return RootPrefix + base64.RawURLEncoding.EncodeToString(rootBytes)
}

func makeNodesRecord(t *testing.T, eps ...*corepb.Endpoint) string {
	t.Helper()
	var raw []byte
	for _, ep := range eps {
		b, err := proto.Marshal(ep)
		if err != nil {
			t.Fatal(err)
		}
		raw = protowire.AppendTag(raw, 1, protowire.BytesType)
		raw = protowire.AppendBytes(raw, b)
	}
	return NodesPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func TestLiveCapturedRootRecordsVerify(t *testing.T) {
	cases := []struct {
		name  string
		url   string
		txt   string
		eRoot string
		lRoot string
		seq   int32
	}{
		{
			name:  "mainnet",
			url:   "tree://AKMQMNAJJBL73LXWPXDI4I5ZWWIZ4AWO34DWQ636QOBBXNFXH3LQS@main.trondisco.net",
			txt:   "tree-root-v1:CjsKGkZPV0Q2V0U3RlMyV1RKVUlWVzNOTzNBTFhREhpHNzYzTTUzTU9QWVdVVkpTVzZDR0UyN0dFNBjaARJXRERNMlQ0RXpJNDVCUmxSZWhHdzZPbC1lYlJfMkRBWGcycFpOLWN5ZE5FOVhVSDJqVzdNNE9PNlN4MGlRQ1R6bE9vWl9lajMzZUNXVmJTd1NrNjRtYWhz",
			eRoot: "FOWD6WE7FS2WTJUIVW3NO3ALXQ",
			lRoot: "G763M53MOPYWUVJSW6CGE27GE4",
			seq:   218,
		},
		{
			name:  "nile",
			url:   "tree://AKMQMNAJJBL73LXWPXDI4I5ZWWIZ4AWO34DWQ636QOBBXNFXH3LQS@nile.trondisco.net",
			txt:   "tree-root-v1:CjwKGkpBV1RRM05BUEw1STJZQUhZWllQNU1VUVBZEhpHNzYzTTUzTU9QWVdVVkpTVzZDR0UyN0dFNBiiyAESV1c1eDF2bGlCOWZrLWZldVMxMmg5aTg5NGhJb3lLMHp5SEZjYUZRZXVzZzlRMWVKSFVHbl83T1lWbUNtUWd3MnRfMjJmeS1qZmw5MGtzdkROWnRManJSdw",
			eRoot: "JAWTQ3NAPL5I2YAHYZYP5MUQPY",
			lRoot: "G763M53MOPYWUVJSW6CGE27GE4",
			seq:   25634,
		},
	}

	for _, tc := range cases {
		link, err := ParseLinkEntry(tc.url)
		if err != nil {
			t.Fatalf("%s ParseLinkEntry: %v", tc.name, err)
		}
		root, err := ParseRootEntry(tc.txt, link.PubKey)
		if err != nil {
			t.Fatalf("%s ParseRootEntry: %v", tc.name, err)
		}
		if root.ERoot != tc.eRoot || root.LRoot != tc.lRoot || root.Seq != tc.seq {
			t.Fatalf("%s root mismatch: got (%s,%s,%d), want (%s,%s,%d)",
				tc.name, root.ERoot, root.LRoot, root.Seq, tc.eRoot, tc.lRoot, tc.seq)
		}
	}
}

func TestSyncTreeMultiLevelLinkedAndSecurityRejects(t *testing.T) {
	privA, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	privB, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	treeA := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privA.PublicKey)) + "@a.trondisco.test"
	treeB := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privB.PublicKey)) + "@b.trondisco.test"

	ep1 := &corepb.Endpoint{Address: []byte("198.51.100.1"), Port: 18888, NodeId: make([]byte, 64)}
	ep2 := &corepb.Endpoint{Address: []byte("198.51.100.2"), AddressIpv6: []byte("2001:db8::2"), Port: 18889, NodeId: make([]byte, 64)}
	nodesA := makeNodesRecord(t, ep1)
	nodesB := makeNodesRecord(t, ep2)
	nodesAHash := EntryHash(nodesA)
	nodesBHash := EntryHash(nodesB)

	branchA := BranchPrefix + nodesAHash
	branchAHash := EntryHash(branchA)
	linkEmpty := BranchPrefix
	linkEmptyHash := EntryHash(linkEmpty)
	lRootA := BranchPrefix + EntryHash(treeB)
	lRootAHash := EntryHash(lRootA)

	rootA := makeSignedRootRecord(t, privA, branchAHash, lRootAHash, 7)
	rootB := makeSignedRootRecord(t, privB, nodesBHash, linkEmptyHash, 3)

	res := mockTXTResolver{
		"a.trondisco.test":                  {rootA},
		branchAHash + ".a.trondisco.test":   {branchA},
		nodesAHash + ".a.trondisco.test":    {nodesA},
		lRootAHash + ".a.trondisco.test":    {lRootA},
		EntryHash(treeB) + ".a.trondisco.test": {treeB},
		"b.trondisco.test":                  {rootB},
		nodesBHash + ".b.trondisco.test":    {nodesB},
		linkEmptyHash + ".b.trondisco.test": {linkEmpty},
	}

	client := NewClient([]string{treeA}, false, nil)
	client.resolver = res
	nodes, err := client.SyncTree(context.Background(), treeA)
	if err != nil {
		t.Fatalf("SyncTree: %v", err)
	}
	if len(nodes) != 2 {
		t.Fatalf("SyncTree got %d nodes, want 2: %+v", len(nodes), nodes)
	}
	if nodes[0].Addr(false) != "198.51.100.1:18888" || nodes[1].Addr(true) != "[2001:db8::2]:18889" {
		t.Fatalf("unexpected addresses: %q, %q", nodes[0].Addr(false), nodes[1].Addr(true))
	}

	// Verify tampered signature is rejected.
	linkA, _ := ParseLinkEntry(treeA)
	if _, err := ParseRootEntry(rootB, linkA.PubKey); err == nil {
		t.Fatal("expected ParseRootEntry to reject wrong signing key")
	}

	// Verify hash mismatch is rejected.
	tamperedRes := mockTXTResolver{
		"b.trondisco.test":                  {rootB},
		nodesBHash + ".b.trondisco.test":    {nodesA}, // wrong content for hash
		linkEmptyHash + ".b.trondisco.test": {linkEmpty},
	}
	badClient := NewClient([]string{treeB}, false, nil)
	badClient.resolver = tamperedRes
	if _, err := badClient.SyncTree(context.Background(), treeB); err == nil {
		t.Fatal("expected SyncTree to reject hash-mismatched entry")
	}
}

type slowCancelResolver struct {
	started chan struct{}
	once    atomic.Bool
}

func (s *slowCancelResolver) LookupTXT(ctx context.Context, _ string) ([]string, error) {
	if s.once.CompareAndSwap(false, true) {
		close(s.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestDNSValidationAndSecurityHardening(t *testing.T) {
	// 1) ParseNodesEntry independently validates IPv4 and IPv6 and rejects non-public IPs / hostnames.
	rec := makeNodesRecord(t,
		&corepb.Endpoint{Address: []byte("internal.corp.local"), AddressIpv6: []byte("::1"), Port: 18888, NodeId: make([]byte, 64)},
		&corepb.Endpoint{Address: []byte("internal.corp.local"), AddressIpv6: []byte("2001:db8::5"), Port: 18888, NodeId: make([]byte, 64)},
		&corepb.Endpoint{Address: []byte("127.0.0.1"), Port: 18888, NodeId: make([]byte, 64)},
		&corepb.Endpoint{Address: []byte("10.0.0.1"), Port: 18888, NodeId: make([]byte, 64)},
		&corepb.Endpoint{Address: []byte("169.254.169.254"), Port: 18888, NodeId: make([]byte, 64)},
		&corepb.Endpoint{Address: []byte("198.51.100.10"), Port: 18888, NodeId: make([]byte, 64)},
	)
	parsed, err := ParseNodesEntry(rec)
	if err != nil {
		t.Fatalf("ParseNodesEntry: %v", err)
	}
	if len(parsed.Nodes) != 2 {
		t.Fatalf("expected 2 valid public endpoints, got %d: %+v", len(parsed.Nodes), parsed.Nodes)
	}
	if parsed.Nodes[0].IPv4 != "" || parsed.Nodes[0].Addr(false) != "" || parsed.Nodes[0].Addr(true) != "[2001:db8::5]:18888" {
		t.Fatalf("unexpected v6-only sanitized node: %+v", parsed.Nodes[0])
	}
	if parsed.Nodes[1].Addr(false) != "198.51.100.10:18888" {
		t.Fatalf("unexpected v4 sanitized node: %+v", parsed.Nodes[1])
	}

	// 2) Stop() cancels an in-flight slow lookup promptly.
	slow := &slowCancelResolver{started: make(chan struct{})}
	priv, _ := ethcrypto.GenerateKey()
	treeURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@slow.test"
	c := NewClient([]string{treeURL}, false, nil)
	c.resolver = slow
	c.syncDelay = time.Millisecond
	c.Start()
	select {
	case <-slow.started:
	case <-time.After(time.Second):
		t.Fatal("slow resolver never started")
	}
	stopDone := make(chan struct{})
	go func() {
		c.Stop()
		close(stopDone)
	}()
	select {
	case <-stopDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("dns.Client.Stop() hung on in-flight LookupTXT")
	}

	// 3) Multi-TXT tolerance, unnormalized cycle dedup, and seq rollback rejection.
	ep := &corepb.Endpoint{Address: []byte("198.51.100.42"), Port: 18888, NodeId: make([]byte, 64)}
	nodesRec := makeNodesRecord(t, ep)
	nodesHash := EntryHash(nodesRec)
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)

	pubB32 := b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey))
	lowerURL := LinkPrefix + strings.ToLower(pubB32) + "@EXAMPLE.TEST."
	lRootBranch := BranchPrefix + EntryHash(lowerURL)
	lRootHash := EntryHash(lRootBranch)

	rootSeq10 := makeSignedRootRecord(t, priv, nodesHash, lRootHash, 10)
	rootSeq9 := makeSignedRootRecord(t, priv, nodesHash, emptyHash, 9)

	var lookups atomic.Int32
	resMap := mockTXTResolver{
		"example.test":                      {"tree-root-v1:bogus", rootSeq10},
		nodesHash + ".example.test":         {"nodes:invalid", nodesRec},
		lRootHash + ".example.test":         {lRootBranch},
		EntryHash(lowerURL) + ".example.test": {lowerURL},
		"EXAMPLE.TEST.":                     {rootSeq10},
	}
	res := countingTXTResolver{inner: resMap, calls: &lookups}

	c2 := NewClient([]string{LinkPrefix + pubB32 + "@example.test"}, false, nil)
	c2.resolver = res
	got, err := c2.SyncTree(context.Background(), LinkPrefix+pubB32+"@example.test")
	if err != nil {
		t.Fatalf("SyncTree with multi-TXT + unnormalized cycle failed: %v", err)
	}
	if len(got) != 1 || got[0].Addr(false) != "198.51.100.42:18888" {
		t.Fatalf("unexpected nodes: %+v", got)
	}

	// Rollback (seq 9 < seq 10) must be rejected.
	resMap["example.test"] = []string{rootSeq9}
	if _, err := c2.SyncTree(context.Background(), LinkPrefix+pubB32+"@example.test"); err == nil {
		t.Fatal("expected SyncTree to reject RootEntry seq rollback")
	}
}

type countingTXTResolver struct {
	inner TXTResolver
	calls *atomic.Int32
}

func (c countingTXTResolver) LookupTXT(ctx context.Context, name string) ([]string, error) {
	c.calls.Add(1)
	return c.inner.LookupTXT(ctx, name)
}
