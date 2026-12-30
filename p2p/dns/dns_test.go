package dns

import (
	"context"
	"crypto/ecdsa"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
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
		"a.trondisco.test":                     {rootA},
		branchAHash + ".a.trondisco.test":      {branchA},
		nodesAHash + ".a.trondisco.test":       {nodesA},
		lRootAHash + ".a.trondisco.test":       {lRootA},
		EntryHash(treeB) + ".a.trondisco.test": {treeB},
		"b.trondisco.test":                     {rootB},
		nodesBHash + ".b.trondisco.test":       {nodesB},
		linkEmptyHash + ".b.trondisco.test":    {linkEmpty},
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
	if nodes[0].Addr(false) != "198.51.100.1:18888" || nodes[1].Addr(true) != "198.51.100.2:18889" || nodes[1].IPv6 != "2001:db8::2" {
		t.Fatalf("unexpected addresses: %q, %q (ipv6=%q)", nodes[0].Addr(false), nodes[1].Addr(true), nodes[1].IPv6)
	}

	// Java's bulk path follows only configured trees. Explicit SyncTree
	// retains the recursive result above even with the bulk policy enabled.
	var delivered [][]string
	client.SetConfiguredOnly(true)
	client.onNodes = func(addrs []string) { delivered = append(delivered, addrs) }
	client.syncOnce()
	client.SetLocalNodeID(ep1.NodeId)
	client.syncOnce()
	if len(delivered) != 2 || strings.Join(delivered[0], ",") != "198.51.100.1:18888" || len(delivered[1]) != 0 {
		t.Fatalf("configured tree/identity filtering: %v", delivered)
	}
	if again, err := client.SyncTree(context.Background(), treeA); err != nil || len(again) != 2 {
		t.Fatalf("explicit recursive traversal: %v %v", again, err)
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
		"example.test":                        {"tree-root-v1:bogus", rootSeq10},
		nodesHash + ".example.test":           {"nodes:invalid", nodesRec},
		lRootHash + ".example.test":           {lRootBranch},
		EntryHash(lowerURL) + ".example.test": {lowerURL},
		"EXAMPLE.TEST.":                       {rootSeq10},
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

func TestTreeStateBoundedAcrossLinkedTreeRotations(t *testing.T) {
	privRoot, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	rootPubB32 := b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot.PublicKey))
	rootURL := LinkPrefix + rootPubB32 + "@root.trondisco.test"

	epRoot := &corepb.Endpoint{Address: []byte("198.51.100.1"), Port: 18888, NodeId: make([]byte, 64)}
	rootNodesRec := makeNodesRecord(t, epRoot)
	rootNodesHash := EntryHash(rootNodesRec)
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)

	res := make(mockTXTResolver)
	res[rootNodesHash+".root.trondisco.test"] = []string{rootNodesRec}

	client := NewClient([]string{rootURL}, false, nil)
	client.resolver = res

	var lastLinkedURL string
	var lastLinkedPriv *ecdsa.PrivateKey
	var lastLinkedDomain string
	var lastLinkedNodesHash string
	var firstLinkedKey string

	// Simulate 100 successive linked-tree rotations (new signing key + domain each sync).
	for i := 1; i <= 100; i++ {
		privChild, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		childDomain := fmt.Sprintf("child-%d.trondisco.test", i)
		childPubB32 := b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privChild.PublicKey))
		childURL := LinkPrefix + childPubB32 + "@" + childDomain
		childLink, err := ParseLinkEntry(childURL)
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			firstLinkedKey = canonicalTreeKey(childLink)
		}

		epChild := &corepb.Endpoint{
			Address: []byte(fmt.Sprintf("198.51.100.%d", (i%200)+10)),
			Port:    int32(19000 + i),
			NodeId:  make([]byte, 64),
		}
		childNodesRec := makeNodesRecord(t, epChild)
		childNodesHash := EntryHash(childNodesRec)
		childRoot := makeSignedRootRecord(t, privChild, childNodesHash, emptyHash, int32(i+10))

		res[childDomain] = []string{childRoot}
		res[childNodesHash+"."+childDomain] = []string{childNodesRec}
		res[emptyHash+"."+childDomain] = []string{emptyBranch}

		lRootBranch := BranchPrefix + EntryHash(childURL)
		lRootHash := EntryHash(lRootBranch)
		rootRec := makeSignedRootRecord(t, privRoot, rootNodesHash, lRootHash, int32(i))
		res["root.trondisco.test"] = []string{rootRec}
		res[lRootHash+".root.trondisco.test"] = []string{lRootBranch}
		res[EntryHash(childURL)+".root.trondisco.test"] = []string{childURL}

		nodes, err := client.SyncTree(context.Background(), rootURL)
		if err != nil {
			t.Fatalf("rotation %d SyncTree failed: %v", i, err)
		}
		if len(nodes) != 2 {
			t.Fatalf("rotation %d got %d nodes, want 2", i, len(nodes))
		}

		client.mu.Lock()
		stateLen := len(client.treeState)
		client.mu.Unlock()
		if stateLen > maxTreeStateEntries {
			t.Fatalf("rotation %d: len(treeState) = %d exceeds maxTreeStateEntries=%d", i, stateLen, maxTreeStateEntries)
		}

		lastLinkedURL = childURL
		lastLinkedPriv = privChild
		lastLinkedDomain = childDomain
		lastLinkedNodesHash = childNodesHash
	}

	client.mu.Lock()
	finalLen := len(client.treeState)
	_, hasFirst := client.treeState[firstLinkedKey]
	staleSnapshotCount := 0
	for _, st := range client.treeState {
		if client.syncGen-st.lastSeen >= treeSnapshotRetainGens && (len(st.nodes) > 0 || len(st.links) > 0) {
			staleSnapshotCount++
		}
	}
	client.mu.Unlock()

	if finalLen > maxTreeStateEntries {
		t.Fatalf("final len(treeState) = %d, want <= %d", finalLen, maxTreeStateEntries)
	}
	if hasFirst {
		t.Fatal("expected earliest rotated linked tree to be evicted from treeState")
	}
	if staleSnapshotCount != 0 {
		t.Fatalf("found %d stale treeState entries still retaining nodes/links payloads", staleSnapshotCount)
	}

	// Active root and active linked tree must still enforce sequence rollback protection.
	res["root.trondisco.test"] = []string{makeSignedRootRecord(t, privRoot, rootNodesHash, emptyHash, 99)}
	if _, err := client.SyncTree(context.Background(), rootURL); err == nil {
		t.Fatal("expected rollback rejection on active root tree")
	}
	res[lastLinkedDomain] = []string{makeSignedRootRecord(t, lastLinkedPriv, lastLinkedNodesHash, emptyHash, 109)}
	if _, err := client.SyncTree(context.Background(), lastLinkedURL); err == nil {
		t.Fatal("expected rollback rejection on active linked tree")
	}
}

func TestWalkSubtreeTruncationDoesNotFreezeIncompleteSnapshot(t *testing.T) {
	priv, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	domain := "large.trondisco.test"
	pubB32 := b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey))
	treeURL := LinkPrefix + pubB32 + "@" + domain

	resMap := make(mockTXTResolver)
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	resMap[emptyHash+"."+domain] = []string{emptyBranch}

	// Build a tree with more than maxSubtreeVisits (1024) entries:
	// 1 top branch -> 65 mid branches -> 17 leaf NodesEntries each = 1 + 65 + 1105 = 1171 entries > 1024.
	var midHashes []string
	leafCounter := 0
	for m := 0; m < 65; m++ {
		var leafHashes []string
		for l := 0; l < 17; l++ {
			leafCounter++
			ep := &corepb.Endpoint{
				Address: []byte(fmt.Sprintf("198.51.%d.%d", (leafCounter/250)+1, (leafCounter%250)+1)),
				Port:    18888,
				NodeId:  make([]byte, 64),
			}
			rec := makeNodesRecord(t, ep)
			h := EntryHash(rec)
			resMap[h+"."+domain] = []string{rec}
			leafHashes = append(leafHashes, h)
		}
		midRec := BranchPrefix + strings.Join(leafHashes, ",")
		midHash := EntryHash(midRec)
		resMap[midHash+"."+domain] = []string{midRec}
		midHashes = append(midHashes, midHash)
	}
	topRec := BranchPrefix + strings.Join(midHashes, ",")
	topHash := EntryHash(topRec)
	resMap[topHash+"."+domain] = []string{topRec}

	rootSeq5 := makeSignedRootRecord(t, priv, topHash, emptyHash, 5)
	resMap[domain] = []string{rootSeq5}

	var calls atomic.Int32
	client := NewClient([]string{treeURL}, false, nil)
	client.resolver = countingTXTResolver{inner: resMap, calls: &calls}

	// First sync hits maxSubtreeVisits truncation: still returns collected nodes,
	// but marks treeState entry incomplete rather than caching it as complete.
	nodes1, err := client.SyncTree(context.Background(), treeURL)
	if err != nil {
		t.Fatalf("first SyncTree failed: %v", err)
	}
	if len(nodes1) == 0 {
		t.Fatal("expected partial collected nodes to be returned for immediate use")
	}
	link, _ := ParseLinkEntry(treeURL)
	canonKey := canonicalTreeKey(link)

	client.mu.Lock()
	st, ok := client.treeState[canonKey]
	client.mu.Unlock()
	if !ok {
		t.Fatal("expected treeState entry to track root.Seq")
	}
	if !st.incomplete {
		t.Fatal("expected truncated treeState entry to be marked incomplete")
	}
	if st.seq != 5 {
		t.Fatalf("treeState seq = %d, want 5", st.seq)
	}
	if len(st.nodes) != 0 {
		t.Fatalf("truncated treeState should not retain cached nodes, got %d", len(st.nodes))
	}

	// Clear entry cache so we can verify a second sync at the same seq=5 actually
	// re-walks the subtree instead of short-circuiting on cachedTreeSnapshot.
	client.mu.Lock()
	client.cache = make(map[string]Entry)
	client.mu.Unlock()
	beforeCalls := calls.Load()

	nodes2, err := client.SyncTree(context.Background(), treeURL)
	if err != nil {
		t.Fatalf("second SyncTree failed: %v", err)
	}
	if len(nodes2) == 0 {
		t.Fatal("expected second SyncTree to collect nodes on retry")
	}
	// A cached complete snapshot would have done only 1 LookupTXT (for the root).
	if gotDelta := calls.Load() - beforeCalls; gotDelta <= 2 {
		t.Fatalf("second SyncTree short-circuited on truncated snapshot (only %d LookupTXT calls)", gotDelta)
	}

	// Rollback protection must still reject seq 4 < seq 5 even when seq 5 was truncated.
	resMap[domain] = []string{makeSignedRootRecord(t, priv, topHash, emptyHash, 4)}
	if _, err := client.SyncTree(context.Background(), treeURL); err == nil {
		t.Fatal("expected rollback rejection after truncated seq=5")
	}
}

// NET-36 multi-root: Traversing root 1 across > maxTreeStateEntries child trees
// in syncOnce() while root 2 is offline must never evict root 2's rollback
// watermark — even when canonicalTreeKey(root2) < canonicalTreeKey(root1) and
// seq=49 is presented on the very first revisit without restoring seq=50.
func TestMultiRootSyncOnceProtectsLaterConfiguredRootFromEviction(t *testing.T) {
	privA, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	privB, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	root1Domain := "root1.trondisco.test"
	root2Domain := "root2.trondisco.test"
	// Deterministically assign whichever pubkey produces the lexically smaller
	// canonicalTreeKey (compressed pubkey hex prefix) to root2 so tie-breaking
	// would evict root2 first if root watermarks were not protected.
	privRoot1, privRoot2 := privA, privB
	keyA := canonicalTreeKey(&LinkEntry{PubKey: &privA.PublicKey, Domain: root2Domain})
	keyB := canonicalTreeKey(&LinkEntry{PubKey: &privB.PublicKey, Domain: root2Domain})
	if keyA < keyB {
		privRoot2, privRoot1 = privA, privB
	}
	root1URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot1.PublicKey)) + "@" + root1Domain
	root2URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot2.PublicKey)) + "@" + root2Domain
	l1, _ := ParseLinkEntry(root1URL)
	l2, _ := ParseLinkEntry(root2URL)
	if canonicalTreeKey(l2) >= canonicalTreeKey(l1) {
		t.Fatalf("expected canonicalTreeKey(root2) < canonicalTreeKey(root1): %s vs %s", canonicalTreeKey(l2), canonicalTreeKey(l1))
	}

	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	ep1 := &corepb.Endpoint{Address: []byte("198.51.100.1"), Port: 18888, NodeId: make([]byte, 64)}
	ep2 := &corepb.Endpoint{Address: []byte("198.51.100.2"), Port: 18888, NodeId: make([]byte, 64)}
	r1Nodes := makeNodesRecord(t, ep1)
	r1NodesHash := EntryHash(r1Nodes)
	r2Nodes := makeNodesRecord(t, ep2)
	r2NodesHash := EntryHash(r2Nodes)

	res := mockTXTResolver{
		r1NodesHash + "." + root1Domain: {r1Nodes},
		emptyHash + "." + root1Domain:   {emptyBranch},
		r2NodesHash + "." + root2Domain: {r2Nodes},
		emptyHash + "." + root2Domain:   {emptyBranch},
	}

	client := NewClient([]string{root1URL, root2URL}, false, nil)
	client.resolver = res

	// Initial sync establishes root2 at seq=50.
	res[root1Domain] = []string{makeSignedRootRecord(t, privRoot1, r1NodesHash, emptyHash, 1)}
	res[root2Domain] = []string{makeSignedRootRecord(t, privRoot2, r2NodesHash, emptyHash, 50)}
	client.syncOnce()

	// Keep root2 offline across 3 rotation rounds while root1 rotates 90 fresh
	// child trees (> maxTreeStateEntries=64) so root2 is NOT refreshed at seq=50.
	delete(res, root2Domain)
	childID := 0
	for round := 2; round <= 4; round++ {
		var linkHashes []string
		for k := 0; k < 30; k++ {
			childID++
			privC, err := ethcrypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			cDomain := fmt.Sprintf("child-%03d.trondisco.test", childID)
			cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
			epC := &corepb.Endpoint{
				Address: []byte(fmt.Sprintf("198.51.%d.%d", (childID/250)+10, (childID%250)+1)),
				Port:    18888,
				NodeId:  make([]byte, 64),
			}
			cNodes := makeNodesRecord(t, epC)
			cNodesHash := EntryHash(cNodes)
			res[cDomain] = []string{makeSignedRootRecord(t, privC, cNodesHash, emptyHash, 1)}
			res[cNodesHash+"."+cDomain] = []string{cNodes}
			res[emptyHash+"."+cDomain] = []string{emptyBranch}
			cLinkHash := EntryHash(cURL)
			res[cLinkHash+"."+root1Domain] = []string{cURL}
			linkHashes = append(linkHashes, cLinkHash)
		}
		lBranch := BranchPrefix + strings.Join(linkHashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+root1Domain] = []string{lBranch}
		res[root1Domain] = []string{makeSignedRootRecord(t, privRoot1, r1NodesHash, lBranchHash, int32(round))}
		client.syncOnce()
	}

	client.mu.Lock()
	totalLen := len(client.treeState)
	savedWatermark, hasWatermark := client.rootSeq[canonicalTreeKey(l2)]
	client.mu.Unlock()
	if totalLen > maxTreeStateEntries {
		t.Fatalf("len(treeState) = %d, want <= %d", totalLen, maxTreeStateEntries)
	}
	if !hasWatermark || savedWatermark != 50 {
		t.Fatalf("root2 watermark lost: has=%v seq=%d, want 50", hasWatermark, savedWatermark)
	}

	// On the VERY FIRST revisit of root2 (without ever restoring seq=50), present
	// rolled-back seq=49 -> MUST be rejected immediately!
	res[root2Domain] = []string{makeSignedRootRecord(t, privRoot2, r2NodesHash, emptyHash, 49)}
	if _, err := client.SyncTree(context.Background(), root2URL); err == nil {
		t.Fatal("expected immediate rollback rejection on root2's first revisit with seq=49 < 50")
	}
}

// NET-36 (Item #2): Three fully populated disjoint configured roots (3 × 32 = 96
// active trees in a single syncOnce round) must strictly respect maxTreeStateEntries (64)
// while preserving rollback watermarks for all 3 configured roots AND all 93 active
// linked child trees (including children evicted from treeState).
func TestDNSClientThreeDisjointPopulatedRootsStrictlyBounded(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	res := make(mockTXTResolver)

	type treeInfo struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
	}
	var roots []treeInfo
	var children []treeInfo
	var urls []string

	for r := 0; r < 3; r++ {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := fmt.Sprintf("disjoint-root-%d.trondisco.test", r)
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		lRoot, _ := ParseLinkEntry(url)
		ep := &corepb.Endpoint{Address: []byte(fmt.Sprintf("198.51.10.%d", r+1)), Port: 18888, NodeId: make([]byte, 64)}
		nodesRec := makeNodesRecord(t, ep)
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}

		var linkHashes []string
		for k := 0; k < 31; k++ {
			privC, err := ethcrypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			cDomain := fmt.Sprintf("disjoint-r%d-c%02d.trondisco.test", r, k)
			cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
			lChild, _ := ParseLinkEntry(cURL)
			epC := &corepb.Endpoint{
				Address: []byte(fmt.Sprintf("198.51.%d.%d", 20+r, k+1)),
				Port:    18888,
				NodeId:  make([]byte, 64),
			}
			cNodes := makeNodesRecord(t, epC)
			cNodesHash := EntryHash(cNodes)
			res[cDomain] = []string{makeSignedRootRecord(t, privC, cNodesHash, emptyHash, 50)}
			res[cNodesHash+"."+cDomain] = []string{cNodes}
			res[emptyHash+"."+cDomain] = []string{emptyBranch}
			cLinkHash := EntryHash(cURL)
			res[cLinkHash+"."+domain] = []string{cURL}
			linkHashes = append(linkHashes, cLinkHash)
			children = append(children, treeInfo{
				priv:      privC,
				domain:    cDomain,
				url:       cURL,
				key:       canonicalTreeKey(lChild),
				nodesHash: cNodesHash,
			})
		}
		lBranch := BranchPrefix + strings.Join(linkHashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+domain] = []string{lBranch}
		res[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, lBranchHash, 10)}

		roots = append(roots, treeInfo{
			priv:      priv,
			domain:    domain,
			url:       url,
			key:       canonicalTreeKey(lRoot),
			nodesHash: nodesHash,
		})
		urls = append(urls, url)
	}

	client := NewClient(urls, false, nil)
	client.resolver = res
	client.syncOnce()

	client.mu.Lock()
	stateLen := len(client.treeState)
	rootSeqLen := len(client.rootSeq)
	watermarkLen := len(client.seqWatermarks)
	var evictedChildren []treeInfo
	for _, ch := range children {
		if _, inState := client.treeState[ch.key]; !inState {
			evictedChildren = append(evictedChildren, ch)
		}
	}
	client.mu.Unlock()
	if stateLen > maxTreeStateEntries {
		t.Fatalf("3×32 disjoint roots retained %d treeState entries, want <= %d", stateLen, maxTreeStateEntries)
	}
	if rootSeqLen != 3 {
		t.Fatalf("rootSeq tracked %d configured roots, want 3", rootSeqLen)
	}
	if watermarkLen != len(children) {
		t.Fatalf("seqWatermarks tracked %d active linked children, want %d", watermarkLen, len(children))
	}
	if len(evictedChildren) < 32 {
		t.Fatalf("expected at least 32 active linked children evicted from treeState, got %d", len(evictedChildren))
	}

	// Immediately revisit EVERY evicted active linked child with rolled-back seq=49 < 50:
	// even though its heavy snapshot was evicted from treeState, its active watermark in
	// seqWatermarks must reject the rollback.
	for i, ch := range evictedChildren {
		client.mu.Lock()
		_, inState := client.treeState[ch.key]
		client.mu.Unlock()
		if inState {
			t.Fatalf("evicted child %d unexpectedly present in treeState before rollback check", i)
		}
		res[ch.domain] = []string{makeSignedRootRecord(t, ch.priv, ch.nodesHash, emptyHash, 49)}
		if _, err := client.SyncTree(context.Background(), ch.url); err == nil {
			t.Fatalf("evicted active linked child %d (%s) accepted rollback seq=49 < 50", i, ch.domain)
		}
	}

	// All 3 configured roots must also reject rollback to seq=9 < 10.
	for i, ri := range roots {
		res[ri.domain] = []string{makeSignedRootRecord(t, ri.priv, ri.nodesHash, emptyHash, 9)}
		if _, err := client.SyncTree(context.Background(), ri.url); err == nil {
			t.Fatalf("root %d failed to reject rollback seq=9 < 10", i)
		}
	}
}

// NET-36 (Item #11): Independently verify that c.rootSeq rejects rollback even
// AFTER a configured root's snapshot has actually been evicted from c.treeState
// (and is absent from c.seqWatermarks).
func TestConfiguredRootWatermarkRejectsRollbackAfterTreeStateEviction(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	res := make(mockTXTResolver)

	type rootInfo struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
	}
	totalRoots := maxTreeStateEntries + 1 // 65 configured roots forces eviction of >= 1 configured root
	roots := make([]rootInfo, 0, totalRoots)
	urls := make([]string, 0, totalRoots)
	for i := 0; i < totalRoots; i++ {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := fmt.Sprintf("cfg-root-%03d.trondisco.test", i)
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		ep := &corepb.Endpoint{
			Address: []byte(fmt.Sprintf("198.51.%d.%d", (i/250)+100, (i%250)+1)),
			Port:    18888,
			NodeId:  make([]byte, 64),
		}
		nodesRec := makeNodesRecord(t, ep)
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}
		res[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, emptyHash, 50)}
		roots = append(roots, rootInfo{
			priv:      priv,
			domain:    domain,
			url:       url,
			key:       canonicalTreeKey(l),
			nodesHash: nodesHash,
		})
		urls = append(urls, url)
	}

	client := NewClient(urls, false, nil)
	client.resolver = res

	// Round 1: all 65 configured roots sync at seq=50.
	client.syncOnce()
	// Round 2: take roots[0] offline while the other 64 roots refresh at gen=2,
	// forcing tier-3 eviction of offline roots[0] out of treeState.
	delete(res, roots[0].domain)
	client.syncOnce()

	client.mu.Lock()
	stateLen := len(client.treeState)
	_, inTreeState := client.treeState[roots[0].key]
	_, inSeqWM := client.seqWatermarks[roots[0].key]
	savedRootSeq, hasRootSeq := client.rootSeq[roots[0].key]
	client.mu.Unlock()

	if stateLen > maxTreeStateEntries {
		t.Fatalf("len(treeState) = %d, want <= %d", stateLen, maxTreeStateEntries)
	}
	if inTreeState {
		t.Fatal("expected offline configured root[0] to be evicted from treeState")
	}
	if inSeqWM {
		t.Fatal("configured root[0] should be tracked in rootSeq, not seqWatermarks")
	}
	if !hasRootSeq || savedRootSeq != 50 {
		t.Fatalf("rootSeq[root0] = (%d, %v), want (50, true)", savedRootSeq, hasRootSeq)
	}

	// Revisit roots[0] with seq=49 < 50: must be rejected solely via c.rootSeq!
	res[roots[0].domain] = []string{makeSignedRootRecord(t, roots[0].priv, roots[0].nodesHash, emptyHash, 49)}
	if _, err := client.SyncTree(context.Background(), roots[0].url); err == nil {
		t.Fatal("expected evicted configured root[0] to reject seq=49 < 50 via c.rootSeq")
	}
}

type controlledOverlapResolver struct {
	mu      sync.Mutex
	records map[string][]string
	onQuery func(name string)
}

func (r *controlledOverlapResolver) LookupTXT(ctx context.Context, name string) ([]string, error) {
	if r.onQuery != nil {
		r.onQuery(name)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	r.mu.Lock()
	vals, ok := r.records[name]
	r.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("nxdomain: %s", name)
	}
	return vals, nil
}

// NET-36 (Item #4): Overlapping concurrent refreshes where seq=50 completes
// while an older seq=49 walk is paused inside walkSubtree must reject seq=49 on
// publication (returning rollback error, zero stale nodes, zero stale link
// recursion, and never moving lastSeen backward or reinstalling seq=49 after eviction).
func TestDNSClientOverlappingRefreshRejectsObsoleteSequence(t *testing.T) {
	runCase := func(t *testing.T, evictNewerBeforeResume bool) {
		privRoot, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		privChild, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		rootDomain := "overlap-root.trondisco.test"
		rootURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot.PublicKey)) + "@" + rootDomain
		lRoot, _ := ParseLinkEntry(rootURL)
		rootKey := canonicalTreeKey(lRoot)

		staleChildDomain := "stale-child.trondisco.test"
		staleChildURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privChild.PublicKey)) + "@" + staleChildDomain

		emptyBranch := BranchPrefix
		emptyHash := EntryHash(emptyBranch)

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.49.1"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.50.1"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)

		staleLinkHash := EntryHash(staleChildURL)
		staleLBranch := BranchPrefix + staleLinkHash
		staleLBranchHash := EntryHash(staleLBranch)

		res := &controlledOverlapResolver{
			records: map[string][]string{
				rootDomain:                          {makeSignedRootRecord(t, privRoot, nodes49Hash, staleLBranchHash, 49)},
				nodes49Hash + "." + rootDomain:      {nodes49},
				nodes50Hash + "." + rootDomain:      {nodes50},
				staleLBranchHash + "." + rootDomain: {staleLBranch},
				staleLinkHash + "." + rootDomain:    {staleChildURL},
				emptyHash + "." + rootDomain:        {emptyBranch},
				staleChildDomain:                    {makeSignedRootRecord(t, privChild, emptyHash, emptyHash, 1)},
				emptyHash + "." + staleChildDomain:  {emptyBranch},
			},
		}

		walk49Entered := make(chan struct{})
		releaseWalk49 := make(chan struct{})
		var paused atomic.Bool
		var releaseOnce sync.Once
		unblockWalk49 := func() {
			releaseOnce.Do(func() { close(releaseWalk49) })
		}
		defer unblockWalk49()

		var staleChildLookups atomic.Int32
		res.onQuery = func(name string) {
			if name == staleChildDomain {
				staleChildLookups.Add(1)
			}
			if name == nodes49Hash+"."+rootDomain && paused.CompareAndSwap(false, true) {
				close(walk49Entered)
				<-releaseWalk49
			}
		}

		client := NewClient([]string{rootURL}, false, nil)
		client.resolver = res

		type syncResult struct {
			nodes []DNSNode
			err   error
		}
		res49Ch := make(chan syncResult, 1)
		go func() {
			nodes, err := client.SyncTree(context.Background(), rootURL)
			res49Ch <- syncResult{nodes: nodes, err: err}
		}()

		select {
		case <-walk49Entered:
		case <-time.After(time.Second):
			t.Fatal("seq=49 walk never paused on nodes49Hash lookup")
		}

		// Advance root to seq=50 and complete a concurrent SyncTree while seq=49 is paused.
		res.mu.Lock()
		res.records[rootDomain] = []string{makeSignedRootRecord(t, privRoot, nodes50Hash, emptyHash, 50)}
		res.mu.Unlock()

		nodes50Out, err := client.SyncTree(context.Background(), rootURL)
		if err != nil {
			t.Fatalf("seq=50 concurrent SyncTree failed: %v", err)
		}
		if len(nodes50Out) != 1 || nodes50Out[0].Addr(false) != "198.51.50.1:18888" {
			t.Fatalf("seq=50 nodes = %+v, want 198.51.50.1:18888", nodes50Out)
		}

		client.mu.Lock()
		gen50 := client.treeState[rootKey].lastSeen
		if evictNewerBeforeResume {
			delete(client.treeState, rootKey)
		}
		client.mu.Unlock()

		// Release older seq=49 traversal: must fail rollback check on publication.
		unblockWalk49()
		r49 := <-res49Ch
		if r49.err == nil {
			t.Fatalf("expected obsolete seq=49 SyncTree to return rollback error, got nodes=%+v", r49.nodes)
		}
		if len(r49.nodes) != 0 {
			t.Fatalf("obsolete seq=49 returned %d stale nodes, want 0", len(r49.nodes))
		}
		if got := staleChildLookups.Load(); got != 0 {
			t.Fatalf("obsolete seq=49 recursed into stale linked child (%d lookups), want 0", got)
		}

		client.mu.Lock()
		st, hasState := client.treeState[rootKey]
		savedRootSeq := client.rootSeq[rootKey]
		client.mu.Unlock()

		if savedRootSeq != 50 {
			t.Fatalf("rootSeq = %d, want 50", savedRootSeq)
		}
		if evictNewerBeforeResume {
			if hasState {
				t.Fatalf("obsolete seq=49 reinstalled evicted treeState entry: %+v", st)
			}
		} else {
			if !hasState || st.seq != 50 {
				t.Fatalf("treeState after obsolete seq=49: has=%v seq=%d, want seq=50", hasState, st.seq)
			}
			if st.lastSeen < gen50 {
				t.Fatalf("older seq=49 moved lastSeen backward: got %d < %d", st.lastSeen, gen50)
			}
		}
	}

	t.Run("retains_newer_snapshot", func(t *testing.T) { runCase(t, false) })
	t.Run("evicted_newer_snapshot_not_reinstalled", func(t *testing.T) { runCase(t, true) })

	// Also verify equal-sequence overlapping refreshes never move lastSeen backward.
	t.Run("equal_seq_monotonic_lastSeen", func(t *testing.T) {
		privRoot, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		rootDomain := "overlap-same-seq.trondisco.test"
		rootURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot.PublicKey)) + "@" + rootDomain
		lRoot, _ := ParseLinkEntry(rootURL)
		rootKey := canonicalTreeKey(lRoot)

		emptyBranch := BranchPrefix
		emptyHash := EntryHash(emptyBranch)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.50.2"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)

		walkAEntered := make(chan struct{})
		releaseWalkA := make(chan struct{})
		var pausedA atomic.Bool
		var releaseOnce sync.Once
		unblockWalkA := func() {
			releaseOnce.Do(func() { close(releaseWalkA) })
		}
		defer unblockWalkA()

		res := &controlledOverlapResolver{
			records: map[string][]string{
				rootDomain:                     {makeSignedRootRecord(t, privRoot, nodes50Hash, emptyHash, 50)},
				nodes50Hash + "." + rootDomain: {nodes50},
				emptyHash + "." + rootDomain:   {emptyBranch},
			},
			onQuery: func(name string) {
				if name == nodes50Hash+"."+rootDomain && pausedA.CompareAndSwap(false, true) {
					close(walkAEntered)
					<-releaseWalkA
				}
			},
		}

		client := NewClient([]string{rootURL}, false, nil)
		client.resolver = res

		errACh := make(chan error, 1)
		go func() {
			_, err := client.SyncTree(context.Background(), rootURL)
			errACh <- err
		}()
		select {
		case <-walkAEntered:
		case <-time.After(time.Second):
			t.Fatal("first equal-seq walk never paused")
		}

		// Second concurrent SyncTree has higher gen (gen=2) and completes first.
		if _, err := client.SyncTree(context.Background(), rootURL); err != nil {
			t.Fatalf("second equal-seq SyncTree failed: %v", err)
		}
		client.mu.Lock()
		genB := client.treeState[rootKey].lastSeen
		client.mu.Unlock()

		unblockWalkA()
		if err := <-errACh; err != nil {
			t.Fatalf("first equal-seq SyncTree failed: %v", err)
		}
		client.mu.Lock()
		gotLastSeen := client.treeState[rootKey].lastSeen
		client.mu.Unlock()
		if gotLastSeen < genB {
			t.Fatalf("older equal-seq walk moved lastSeen backward: got %d < %d", gotLastSeen, genB)
		}
	})
}

type cancelAfterNResolver struct {
	inner     TXTResolver
	cancelAt  int32
	count     atomic.Int32
	cancelCtx context.CancelFunc
}

func (r *cancelAfterNResolver) LookupTXT(ctx context.Context, name string) ([]string, error) {
	if r.count.Add(1) >= r.cancelAt && r.cancelCtx != nil {
		r.cancelCtx()
		return nil, context.Canceled
	}
	return r.inner.LookupTXT(ctx, name)
}

// NET-36 (Items #3 & #11): Repeated partially completed / cancelled SyncTree AND
// failing/cancelled periodic syncOnce rounds must verify context.Canceled identity,
// partial snapshot progress, strict <= 64 treeState & bounded seqWatermarks caps,
// and stale payload pruning on retained entries.
func TestDNSClientFailedAndCancelledPartialSyncsRemainBounded(t *testing.T) {
	t.Run("cancelled_SyncTree_partial_progress_and_bounds", func(t *testing.T) {
		privRoot, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		rootDomain := "partial-root.trondisco.test"
		rootURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot.PublicKey)) + "@" + rootDomain
		emptyBranch := BranchPrefix
		emptyHash := EntryHash(emptyBranch)
		epRoot := &corepb.Endpoint{Address: []byte("198.51.100.1"), Port: 18888, NodeId: make([]byte, 64)}
		rootNodes := makeNodesRecord(t, epRoot)
		rootNodesHash := EntryHash(rootNodes)

		res := mockTXTResolver{
			rootNodesHash + "." + rootDomain: {rootNodes},
			emptyHash + "." + rootDomain:     {emptyBranch},
		}

		client := NewClient([]string{rootURL}, false, nil)
		childID := 0

		// Run 10 rounds of 20 fresh linked children where each SyncTree cancels mid-traversal
		// (after several child trees have already been stored in treeState).
		for round := 1; round <= 10; round++ {
			var linkHashes []string
			var roundChildKeys []string
			for k := 0; k < 20; k++ {
				childID++
				privC, err := ethcrypto.GenerateKey()
				if err != nil {
					t.Fatal(err)
				}
				cDomain := fmt.Sprintf("cancel-child-%03d.trondisco.test", childID)
				cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
				lChild, _ := ParseLinkEntry(cURL)
				roundChildKeys = append(roundChildKeys, canonicalTreeKey(lChild))
				epC := &corepb.Endpoint{
					Address: []byte(fmt.Sprintf("198.51.%d.%d", (childID/250)+50, (childID%250)+1)),
					Port:    18888,
					NodeId:  make([]byte, 64),
				}
				cNodes := makeNodesRecord(t, epC)
				cNodesHash := EntryHash(cNodes)
				res[cDomain] = []string{makeSignedRootRecord(t, privC, cNodesHash, emptyHash, 1)}
				res[cNodesHash+"."+cDomain] = []string{cNodes}
				res[emptyHash+"."+cDomain] = []string{emptyBranch}
				cLinkHash := EntryHash(cURL)
				res[cLinkHash+"."+rootDomain] = []string{cURL}
				linkHashes = append(linkHashes, cLinkHash)
			}
			lBranch := BranchPrefix + strings.Join(linkHashes, ",")
			lBranchHash := EntryHash(lBranch)
			res[lBranchHash+"."+rootDomain] = []string{lBranch}
			res[rootDomain] = []string{makeSignedRootRecord(t, privRoot, rootNodesHash, lBranchHash, int32(round))}

			ctx, cancel := context.WithCancel(context.Background())
			client.resolver = &cancelAfterNResolver{
				inner:     res,
				cancelAt:  50, // root + 20 link entries + ~9 child trees succeed, then cancel mid-walk
				cancelCtx: cancel,
			}
			_, err := client.SyncTree(ctx, rootURL)
			cancel()
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("round %d: expected context.Canceled, got %v", round, err)
			}

			client.mu.Lock()
			n := len(client.treeState)
			wmLen := len(client.seqWatermarks)
			partialStored := 0
			for _, ck := range roundChildKeys {
				if _, ok := client.treeState[ck]; ok {
					partialStored++
				}
			}
			stalePayloads := 0
			curGen := client.syncGen
			for _, st := range client.treeState {
				if curGen > st.lastSeen && curGen-st.lastSeen >= treeSnapshotRetainGens {
					if len(st.nodes) > 0 || len(st.links) > 0 || !st.incomplete {
						stalePayloads++
					}
				}
			}
			client.mu.Unlock()
			if partialStored == 0 {
				t.Fatalf("round %d: expected partial child snapshots to be stored before cancellation", round)
			}
			if n > maxTreeStateEntries {
				t.Fatalf("round %d after cancelled SyncTree: len(treeState) = %d, want <= %d", round, n, maxTreeStateEntries)
			}
			if wmLen > maxSeqWatermarkEntries {
				t.Fatalf("round %d after cancelled SyncTree: len(seqWatermarks) = %d, want <= %d", round, wmLen, maxSeqWatermarkEntries)
			}
			if stalePayloads != 0 {
				t.Fatalf("round %d: found %d stale retained entries with unpruned payloads", round, stalePayloads)
			}
		}
	})

	t.Run("periodic_syncOnce_failures_and_cancel_prune_stale_payloads", func(t *testing.T) {
		privRoot1, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		privRoot2, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		r1Domain := "periodic-ok.trondisco.test"
		r2Domain := "periodic-fail.trondisco.test"
		r1URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot1.PublicKey)) + "@" + r1Domain
		r2URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot2.PublicKey)) + "@" + r2Domain
		emptyBranch := BranchPrefix
		emptyHash := EntryHash(emptyBranch)
		r1Nodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.110.1"), Port: 18888, NodeId: make([]byte, 64)})
		r1NodesHash := EntryHash(r1Nodes)

		res := mockTXTResolver{
			r1NodesHash + "." + r1Domain: {r1Nodes},
			emptyHash + "." + r1Domain:   {emptyBranch},
			// r2Domain intentionally missing -> every syncOnce round fails on root 2.
		}

		var delivered atomic.Int32
		client := NewClient([]string{r1URL, r2URL}, false, func(addrs []string) {
			if len(addrs) > 0 {
				delivered.Add(1)
			}
		})
		client.resolver = res

		// Run 6 periodic syncOnce rounds where root 1 publishes 18 fresh children
		// each round (108 total > 64) and root 2 fails lookup every round.
		childID := 0
		var round1ChildKeys []string
		for round := 1; round <= 6; round++ {
			var linkHashes []string
			for k := 0; k < 18; k++ {
				childID++
				privC, err := ethcrypto.GenerateKey()
				if err != nil {
					t.Fatal(err)
				}
				cDomain := fmt.Sprintf("periodic-child-%03d.trondisco.test", childID)
				cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
				lChild, _ := ParseLinkEntry(cURL)
				if round == 1 {
					round1ChildKeys = append(round1ChildKeys, canonicalTreeKey(lChild))
				}
				epC := &corepb.Endpoint{
					Address: []byte(fmt.Sprintf("198.51.%d.%d", (childID/250)+70, (childID%250)+1)),
					Port:    18888,
					NodeId:  make([]byte, 64),
				}
				cNodes := makeNodesRecord(t, epC)
				cNodesHash := EntryHash(cNodes)
				res[cDomain] = []string{makeSignedRootRecord(t, privC, cNodesHash, emptyHash, 1)}
				res[cNodesHash+"."+cDomain] = []string{cNodes}
				res[emptyHash+"."+cDomain] = []string{emptyBranch}
				cLinkHash := EntryHash(cURL)
				res[cLinkHash+"."+r1Domain] = []string{cURL}
				linkHashes = append(linkHashes, cLinkHash)
			}
			lBranch := BranchPrefix + strings.Join(linkHashes, ",")
			lBranchHash := EntryHash(lBranch)
			res[lBranchHash+"."+r1Domain] = []string{lBranch}
			res[r1Domain] = []string{makeSignedRootRecord(t, privRoot1, r1NodesHash, lBranchHash, int32(round))}

			client.syncOnce()

			client.mu.Lock()
			stateLen := len(client.treeState)
			wmLen := len(client.seqWatermarks)
			curGen := client.syncGen
			stalePayloads := 0
			for _, st := range client.treeState {
				if curGen > st.lastSeen && curGen-st.lastSeen >= treeSnapshotRetainGens {
					if len(st.nodes) > 0 || len(st.links) > 0 || !st.incomplete {
						stalePayloads++
					}
				}
			}
			client.mu.Unlock()
			if stateLen > maxTreeStateEntries {
				t.Fatalf("periodic round %d: len(treeState) = %d, want <= %d", round, stateLen, maxTreeStateEntries)
			}
			if wmLen > maxSeqWatermarkEntries {
				t.Fatalf("periodic round %d: len(seqWatermarks) = %d, want <= %d", round, wmLen, maxSeqWatermarkEntries)
			}
			if stalePayloads != 0 {
				t.Fatalf("periodic round %d: found %d stale retained snapshots with unpruned payloads", round, stalePayloads)
			}
		}
		if delivered.Load() != 6 {
			t.Fatalf("expected root1 partial progress delivered across 6 failing-root2 syncOnce rounds, got %d", delivered.Load())
		}
		// Verify round-1 entries still retained (if any) have had their payloads pruned.
		client.mu.Lock()
		for _, ck := range round1ChildKeys {
			if st, ok := client.treeState[ck]; ok && (len(st.nodes) > 0 || len(st.links) > 0 || !st.incomplete) {
				client.mu.Unlock()
				t.Fatalf("round-1 child %s still retains unpruned payload after 6 syncOnce rounds", ck)
			}
		}
		client.mu.Unlock()

		// Now exercise a mid-walk cancellation of periodic syncOnce (cancelling client.ctx):
		// partial snapshots are written before cancel, onNodes is skipped, defer pruneTreeState
		// still bounds treeState <= 64 and prunes stale payloads, and client.ctx.Err() is context.Canceled.
		var linkHashes []string
		var round7ChildKeys []string
		for k := 0; k < 18; k++ {
			childID++
			privC, err := ethcrypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			cDomain := fmt.Sprintf("periodic-child-%03d.trondisco.test", childID)
			cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
			lChild, _ := ParseLinkEntry(cURL)
			round7ChildKeys = append(round7ChildKeys, canonicalTreeKey(lChild))
			epC := &corepb.Endpoint{
				Address: []byte(fmt.Sprintf("198.51.%d.%d", (childID/250)+90, (childID%250)+1)),
				Port:    18888,
				NodeId:  make([]byte, 64),
			}
			cNodes := makeNodesRecord(t, epC)
			cNodesHash := EntryHash(cNodes)
			res[cDomain] = []string{makeSignedRootRecord(t, privC, cNodesHash, emptyHash, 1)}
			res[cNodesHash+"."+cDomain] = []string{cNodes}
			res[emptyHash+"."+cDomain] = []string{emptyBranch}
			cLinkHash := EntryHash(cURL)
			res[cLinkHash+"."+r1Domain] = []string{cURL}
			linkHashes = append(linkHashes, cLinkHash)
		}
		lBranch := BranchPrefix + strings.Join(linkHashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+r1Domain] = []string{lBranch}
		res[r1Domain] = []string{makeSignedRootRecord(t, privRoot1, r1NodesHash, lBranchHash, 7)}

		beforeDelivered := delivered.Load()
		client.resolver = &cancelAfterNResolver{
			inner:     res,
			cancelAt:  45, // root1 + link entries + partial round-7 children succeed, then cancel client.ctx
			cancelCtx: client.cancel,
		}
		client.syncOnce()

		if !errors.Is(client.ctx.Err(), context.Canceled) {
			t.Fatalf("expected client.ctx.Err() == context.Canceled, got %v", client.ctx.Err())
		}
		if delivered.Load() != beforeDelivered {
			t.Fatal("cancelled syncOnce should not deliver partial addresses to onNodes")
		}
		client.mu.Lock()
		finalStateLen := len(client.treeState)
		finalWMLen := len(client.seqWatermarks)
		partialRound7 := 0
		for _, ck := range round7ChildKeys {
			if _, ok := client.treeState[ck]; ok {
				partialRound7++
			}
		}
		finalStale := 0
		curGen := client.syncGen
		for _, st := range client.treeState {
			if curGen > st.lastSeen && curGen-st.lastSeen >= treeSnapshotRetainGens {
				if len(st.nodes) > 0 || len(st.links) > 0 || !st.incomplete {
					finalStale++
				}
			}
		}
		client.mu.Unlock()
		if partialRound7 == 0 {
			t.Fatal("expected partial round-7 child snapshots before syncOnce cancellation")
		}
		if finalStateLen > maxTreeStateEntries {
			t.Fatalf("after cancelled syncOnce: len(treeState) = %d, want <= %d", finalStateLen, maxTreeStateEntries)
		}
		if finalWMLen > maxSeqWatermarkEntries {
			t.Fatalf("after cancelled syncOnce: len(seqWatermarks) = %d, want <= %d", finalWMLen, maxSeqWatermarkEntries)
		}
		if finalStale != 0 {
			t.Fatalf("after cancelled syncOnce: found %d stale retained entries with unpruned payloads", finalStale)
		}
	})
}

// NET-36 (Round-4 Finding #1): Two-generation 3-root rotation where roots 1-2
// rotate to 62 fresh children on gen=2 and root 3's lexically-smallest unchanged
// child presents rolled-back seq=49 < 50 must NEVER evict root 3's active child
// watermarks mid-syncOnce or accept the rollback.
func TestDNSClientMultiRootRotationPreservesThirdRootChildWatermarks(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	res := make(mockTXTResolver)

	type childSpec struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
		ip        string
	}
	makeChild := func(domain, ip string, seq int32) childSpec {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		nodesRec := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(ip), Port: 18888, NodeId: make([]byte, 64)})
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}
		res[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, emptyHash, seq)}
		return childSpec{
			priv:      priv,
			domain:    domain,
			url:       url,
			key:       canonicalTreeKey(l),
			nodesHash: nodesHash,
			ip:        ip,
		}
	}

	// Generate 93 child trees and sort by canonicalTreeKey so root 3 gets the
	// 31 lexically-smallest keys (adversarial tie-break ordering).
	allGen1 := make([]childSpec, 0, 93)
	for i := 0; i < 93; i++ {
		allGen1 = append(allGen1, makeChild(
			fmt.Sprintf("rot-g1-%03d.trondisco.test", i),
			fmt.Sprintf("198.51.1.%d", i+10),
			50,
		))
	}
	sort.Slice(allGen1, func(i, j int) bool { return allGen1[i].key < allGen1[j].key })

	root3Children := allGen1[:31] // lexically smallest!
	root1Children := allGen1[31:62]
	root2Children := allGen1[62:93]

	type rootSpec struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		nodesHash string
	}
	attachChildren := func(r rootSpec, children []childSpec, seq int32) {
		var linkHashes []string
		for _, ch := range children {
			lh := EntryHash(ch.url)
			res[lh+"."+r.domain] = []string{ch.url}
			linkHashes = append(linkHashes, lh)
		}
		lBranch := BranchPrefix + strings.Join(linkHashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+r.domain] = []string{lBranch}
		res[r.domain] = []string{makeSignedRootRecord(t, r.priv, r.nodesHash, lBranchHash, seq)}
	}

	var roots [3]rootSpec
	var rootURLs []string
	for r := 0; r < 3; r++ {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := fmt.Sprintf("rot-root-%d.trondisco.test", r)
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		nodesRec := makeNodesRecord(t, &corepb.Endpoint{
			Address: []byte(fmt.Sprintf("198.51.5.%d", r+1)),
			Port:    18888,
			NodeId:  make([]byte, 64),
		})
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}
		roots[r] = rootSpec{priv: priv, domain: domain, url: url, nodesHash: nodesHash}
		rootURLs = append(rootURLs, url)
	}
	attachChildren(roots[0], root1Children, 10)
	attachChildren(roots[1], root2Children, 10)
	attachChildren(roots[2], root3Children, 10)

	var deliveredMu sync.Mutex
	var lastDelivered []string
	client := NewClient(rootURLs, false, func(addrs []string) {
		deliveredMu.Lock()
		lastDelivered = append([]string(nil), addrs...)
		deliveredMu.Unlock()
	})
	client.resolver = res

	// Generation 1: establish all 3 roots and all 93 children at seq=50.
	client.syncOnce()
	client.mu.Lock()
	if len(client.treeState) > maxTreeStateEntries {
		client.mu.Unlock()
		t.Fatalf("gen1 len(treeState) = %d, want <= %d", len(client.treeState), maxTreeStateEntries)
	}
	if len(client.seqWatermarks) != 93 {
		client.mu.Unlock()
		t.Fatalf("gen1 len(seqWatermarks) = %d, want 93", len(client.seqWatermarks))
	}
	client.mu.Unlock()

	// Generation 2: roots 0 and 1 rotate to 62 brand-new children while root 2
	// stays linked to root3Children, and root 2's lexically-smallest child
	// attempts a rollback to seq=49 < 50 with a distinct poisoned IP.
	newR1 := make([]childSpec, 31)
	newR2 := make([]childSpec, 31)
	for i := 0; i < 31; i++ {
		newR1[i] = makeChild(fmt.Sprintf("rot-g2-r1-%02d.trondisco.test", i), fmt.Sprintf("198.51.21.%d", i+1), 50)
		newR2[i] = makeChild(fmt.Sprintf("rot-g2-r2-%02d.trondisco.test", i), fmt.Sprintf("198.51.22.%d", i+1), 50)
	}
	attachChildren(roots[0], newR1, 11)
	attachChildren(roots[1], newR2, 11)

	victim := root3Children[0]
	poisonIP := "198.51.249.99"
	poisonNodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(poisonIP), Port: 18888, NodeId: make([]byte, 64)})
	poisonNodesHash := EntryHash(poisonNodes)
	res[poisonNodesHash+"."+victim.domain] = []string{poisonNodes}
	res[victim.domain] = []string{makeSignedRootRecord(t, victim.priv, poisonNodesHash, emptyHash, 49)}

	// Reset gen-1 callback output so gen-2 assertions positively verify gen-2 delivery.
	deliveredMu.Lock()
	lastDelivered = nil
	deliveredMu.Unlock()

	client.syncOnce()

	deliveredMu.Lock()
	deliveredSet := make(map[string]struct{}, len(lastDelivered))
	for _, addr := range lastDelivered {
		deliveredSet[addr] = struct{}{}
	}
	deliveredMu.Unlock()
	if _, poisoned := deliveredSet[poisonIP+":18888"]; poisoned {
		t.Fatalf("gen2 syncOnce delivered rolled-back seq=49 node %s:18888 from root 3's lexically-smallest child", poisonIP)
	}
	for i, ch := range newR1 {
		if _, ok := deliveredSet[ch.ip+":18888"]; !ok {
			t.Fatalf("gen2 syncOnce did not deliver root1 replacement child %d (%s:18888)", i, ch.ip)
		}
	}
	for i, ch := range newR2 {
		if _, ok := deliveredSet[ch.ip+":18888"]; !ok {
			t.Fatalf("gen2 syncOnce did not deliver root2 replacement child %d (%s:18888)", i, ch.ip)
		}
	}

	client.mu.Lock()
	stateLen := len(client.treeState)
	wmLen := len(client.seqWatermarks)
	for i, ch := range root3Children {
		wm, ok := client.seqWatermarks[ch.key]
		if !ok || wm.seq != 50 {
			client.mu.Unlock()
			t.Fatalf("root3 child %d lost watermark across rotation: ok=%v seq=%d, want 50", i, ok, wm.seq)
		}
	}
	client.mu.Unlock()
	if stateLen > maxTreeStateEntries {
		t.Fatalf("gen2 len(treeState) = %d, want <= %d", stateLen, maxTreeStateEntries)
	}
	if wmLen > maxSeqWatermarkEntries {
		t.Fatalf("gen2 len(seqWatermarks) = %d, want <= %d", wmLen, maxSeqWatermarkEntries)
	}

	// Direct SyncTree on victim must also reject seq=49 < 50.
	if _, err := client.SyncTree(context.Background(), victim.url); err == nil {
		t.Fatal("expected direct SyncTree on root 3's lexically-smallest child to reject seq=49 < 50")
	}
}

// NET-36 (Round-4 Finding #2): Six overlapping non-configured SyncTree calls
// (each visiting 32 disjoint trees = 192 total) completing in strict reverse
// generation order (6..1) must NEVER exceed maxSeqWatermarkEntries (128) or
// maxTreeStateEntries (64) and must retain zero stale snapshot payloads.
func TestDNSClientReverseOrderCompletionEnforcesWatermarkAndStaleBounds(t *testing.T) {
	const numSyncs = 6
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	records := make(map[string][]string)

	rootURLs := make([]string, numSyncs)
	pauseDomains := make([]string, numSyncs)
	for g := 0; g < numSyncs; g++ {
		privR, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		rDomain := fmt.Sprintf("rev-root-%d.trondisco.test", g)
		rURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privR.PublicKey)) + "@" + rDomain
		rNodes := makeNodesRecord(t, &corepb.Endpoint{
			Address: []byte(fmt.Sprintf("198.51.%d.1", 120+g)),
			Port:    18888,
			NodeId:  make([]byte, 64),
		})
		rNodesHash := EntryHash(rNodes)
		records[rNodesHash+"."+rDomain] = []string{rNodes}
		records[emptyHash+"."+rDomain] = []string{emptyBranch}

		var linkHashes []string
		for k := 0; k < 31; k++ {
			privC, err := ethcrypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			cDomain := fmt.Sprintf("rev-g%d-c%02d.trondisco.test", g, k)
			cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
			if k == 0 {
				pauseDomains[g] = cDomain
			}
			cNodes := makeNodesRecord(t, &corepb.Endpoint{
				Address: []byte(fmt.Sprintf("198.51.%d.%d", 130+g, k+1)),
				Port:    18888,
				NodeId:  make([]byte, 64),
			})
			cNodesHash := EntryHash(cNodes)
			records[cDomain] = []string{makeSignedRootRecord(t, privC, cNodesHash, emptyHash, 1)}
			records[cNodesHash+"."+cDomain] = []string{cNodes}
			records[emptyHash+"."+cDomain] = []string{emptyBranch}
			lh := EntryHash(cURL)
			records[lh+"."+rDomain] = []string{cURL}
			linkHashes = append(linkHashes, lh)
		}
		lBranch := BranchPrefix + strings.Join(linkHashes, ",")
		lBranchHash := EntryHash(lBranch)
		records[lBranchHash+"."+rDomain] = []string{lBranch}
		records[rDomain] = []string{makeSignedRootRecord(t, privR, rNodesHash, lBranchHash, 1)}
		rootURLs[g] = rURL
	}

	entered := make([]chan struct{}, numSyncs)
	release := make([]chan struct{}, numSyncs)
	var paused [numSyncs]atomic.Bool
	var releaseOnce [numSyncs]sync.Once
	domainToIdx := make(map[string]int, numSyncs)
	for g := 0; g < numSyncs; g++ {
		entered[g] = make(chan struct{})
		release[g] = make(chan struct{})
		domainToIdx[pauseDomains[g]] = g
	}
	unblockAll := func() {
		for g := 0; g < numSyncs; g++ {
			idx := g
			releaseOnce[idx].Do(func() { close(release[idx]) })
		}
	}
	defer unblockAll()

	res := &controlledOverlapResolver{
		records: records,
		onQuery: func(name string) {
			if idx, ok := domainToIdx[name]; ok && paused[idx].CompareAndSwap(false, true) {
				close(entered[idx])
				<-release[idx]
			}
		},
	}

	// Non-configured client (0 configuredRoots -> watermark limit is 128).
	client := NewClient(nil, false, nil)
	client.resolver = res

	type revResult struct {
		nodes []DNSNode
		err   error
	}
	resChs := make([]chan revResult, numSyncs)
	for g := 0; g < numSyncs; g++ {
		idx := g
		resChs[idx] = make(chan revResult, 1)
		go func() {
			nodes, err := client.SyncTree(context.Background(), rootURLs[idx])
			resChs[idx] <- revResult{nodes: nodes, err: err}
		}()
		select {
		case <-entered[idx]:
		case <-time.After(2 * time.Second):
			t.Fatalf("SyncTree %d never paused at first child lookup", idx)
		}
	}

	// Complete strictly in reverse generation order: 5, 4, 3, 2, 1, 0 (gens 6..1).
	for g := numSyncs - 1; g >= 0; g-- {
		releaseOnce[g].Do(func() { close(release[g]) })
		select {
		case res := <-resChs[g]:
			if res.err != nil {
				t.Fatalf("reverse SyncTree %d failed: %v", g, res.err)
			}
			if len(res.nodes) != maxTreesPerSync {
				t.Fatalf("reverse SyncTree %d returned %d nodes, want %d (must traverse all 32 trees)", g, len(res.nodes), maxTreesPerSync)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("reverse SyncTree %d timed out", g)
		}

		client.mu.Lock()
		stateLen := len(client.treeState)
		wmLen := len(client.seqWatermarks)
		latestGen := client.syncGen
		stalePayloads := 0
		for _, st := range client.treeState {
			if latestGen > st.lastSeen && latestGen-st.lastSeen >= treeSnapshotRetainGens {
				if len(st.nodes) > 0 || len(st.links) > 0 || !st.incomplete {
					stalePayloads++
				}
			}
		}
		client.mu.Unlock()

		if stateLen > maxTreeStateEntries {
			t.Fatalf("after completing gen %d: len(treeState) = %d, want <= %d", g+1, stateLen, maxTreeStateEntries)
		}
		if wmLen > maxSeqWatermarkEntries {
			t.Fatalf("after completing gen %d: len(seqWatermarks) = %d, want <= %d", g+1, wmLen, maxSeqWatermarkEntries)
		}
		if stalePayloads != 0 {
			t.Fatalf("after completing gen %d: found %d stale retained snapshots with unpruned payloads", g+1, stalePayloads)
		}
	}
}

// NET-36 (Round-4 Finding #3): If a parent tree is superseded by a newer
// publication while an older refresh is paused inside a linked child's lookup
// (whether the parent snapshot was freshly resolved or served from cache), the
// older refresh must discard obsolete nodes, skip remaining obsolete children,
// and return a superseded/rollback error; syncOnce must also drop superseded
// roots before invoking onNodes.
func TestDNSClientParentSupersededDuringLinkedChildLookup(t *testing.T) {
	runChildBarrierCase := func(t *testing.T, cachedParent bool) {
		privRoot, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		privC1, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		privC2, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		rootDomain := "child-barrier-root.trondisco.test"
		rootURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot.PublicKey)) + "@" + rootDomain
		lRoot, _ := ParseLinkEntry(rootURL)
		rootKey := canonicalTreeKey(lRoot)

		c1Domain := "child-barrier-c1.trondisco.test"
		c1URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC1.PublicKey)) + "@" + c1Domain
		lC1, _ := ParseLinkEntry(c1URL)
		c1Key := canonicalTreeKey(lC1)

		c2Domain := "child-barrier-c2.trondisco.test"
		c2URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC2.PublicKey)) + "@" + c2Domain

		emptyBranch := BranchPrefix
		emptyHash := EntryHash(emptyBranch)

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.49.10"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.50.10"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)
		c1Nodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.49.11"), Port: 18888, NodeId: make([]byte, 64)})
		c1NodesHash := EntryHash(c1Nodes)
		c2Nodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.49.12"), Port: 18888, NodeId: make([]byte, 64)})
		c2NodesHash := EntryHash(c2Nodes)

		c1LinkHash := EntryHash(c1URL)
		c2LinkHash := EntryHash(c2URL)
		lBranch49 := BranchPrefix + c1LinkHash + "," + c2LinkHash
		lBranch49Hash := EntryHash(lBranch49)

		res := &controlledOverlapResolver{
			records: map[string][]string{
				rootDomain:                       {makeSignedRootRecord(t, privRoot, nodes49Hash, lBranch49Hash, 49)},
				nodes49Hash + "." + rootDomain:   {nodes49},
				nodes50Hash + "." + rootDomain:   {nodes50},
				lBranch49Hash + "." + rootDomain: {lBranch49},
				c1LinkHash + "." + rootDomain:    {c1URL},
				c2LinkHash + "." + rootDomain:    {c2URL},
				emptyHash + "." + rootDomain:     {emptyBranch},
				c1NodesHash + "." + c1Domain:     {c1Nodes},
				emptyHash + "." + c1Domain:       {emptyBranch},
				c2Domain:                         {makeSignedRootRecord(t, privC2, c2NodesHash, emptyHash, 1)},
				c2NodesHash + "." + c2Domain:     {c2Nodes},
				emptyHash + "." + c2Domain:       {emptyBranch},
			},
		}

		client := NewClient([]string{rootURL}, false, nil)
		client.resolver = res

		if cachedParent {
			// Prime treeState with complete parent seq=49 snapshot while c1 is
			// missing so parent hits cacheHit on the subsequent refresh.
			if _, err := client.SyncTree(context.Background(), rootURL); err != nil {
				t.Fatalf("prime cached parent failed: %v", err)
			}
			client.mu.Lock()
			st, ok := client.treeState[rootKey]
			// Clear the low-level entry cache so nodes49Lookups == 0 positively
			// proves Refresh A took the treeState snapshot cache-hit path.
			client.cache = make(map[string]Entry)
			client.mu.Unlock()
			if !ok || st.incomplete || st.seq != 49 {
				t.Fatalf("expected cached complete seq=49 parent snapshot, got ok=%v st=%+v", ok, st)
			}
		}

		// Publish c1's root record and install the pause barrier on c1Domain lookup.
		res.mu.Lock()
		res.records[c1Domain] = []string{makeSignedRootRecord(t, privC1, c1NodesHash, emptyHash, 1)}
		res.mu.Unlock()

		c1Entered := make(chan struct{})
		releaseC1 := make(chan struct{})
		var paused atomic.Bool
		var releaseOnce sync.Once
		unblockC1 := func() { releaseOnce.Do(func() { close(releaseC1) }) }
		defer unblockC1()

		var nodes49Lookups, c2Lookups atomic.Int32
		res.onQuery = func(name string) {
			switch name {
			case nodes49Hash + "." + rootDomain:
				nodes49Lookups.Add(1)
			case c2Domain:
				c2Lookups.Add(1)
			case c1Domain:
				if paused.CompareAndSwap(false, true) {
					close(c1Entered)
					<-releaseC1
				}
			}
		}

		type syncRes struct {
			nodes []DNSNode
			err   error
		}
		resACh := make(chan syncRes, 1)
		go func() {
			nodes, err := client.SyncTree(context.Background(), rootURL)
			resACh <- syncRes{nodes: nodes, err: err}
		}()

		select {
		case <-c1Entered:
		case <-time.After(time.Second):
			t.Fatal("Refresh A never paused inside linked child c1 lookup")
		}
		if cachedParent && nodes49Lookups.Load() != 0 {
			t.Fatalf("expected cachedParent hit to skip nodes49Hash lookup, got %d", nodes49Lookups.Load())
		}

		// Supersede parent to seq=50 (removing c1 & c2) and complete Refresh B.
		res.mu.Lock()
		res.records[rootDomain] = []string{makeSignedRootRecord(t, privRoot, nodes50Hash, emptyHash, 50)}
		res.mu.Unlock()

		nodesB, err := client.SyncTree(context.Background(), rootURL)
		if err != nil {
			t.Fatalf("Refresh B (seq=50) failed: %v", err)
		}
		if len(nodesB) != 1 || nodesB[0].Addr(false) != "198.51.50.10:18888" {
			t.Fatalf("Refresh B nodes = %+v, want 198.51.50.10:18888", nodesB)
		}

		// Release Refresh A: must reject superseded seq=49, skip c2, return zero nodes,
		// and preserve Refresh B's empty activeRootChildren[rootKey].
		unblockC1()
		rA := <-resACh
		if rA.err == nil {
			t.Fatalf("expected superseded Refresh A to fail, got nodes=%+v", rA.nodes)
		}
		if len(rA.nodes) != 0 {
			t.Fatalf("superseded Refresh A returned %d obsolete nodes, want 0", len(rA.nodes))
		}
		if got := c2Lookups.Load(); got != 0 {
			t.Fatalf("superseded Refresh A still queried second obsolete child c2 (%d times)", got)
		}
		client.mu.Lock()
		_, c1Cached := client.treeState[c1Key]
		activeChildren := len(client.activeRootChildren[rootKey])
		client.mu.Unlock()
		if c1Cached {
			t.Fatal("superseded child lookup should not publish obsolete child snapshot into treeState")
		}
		if activeChildren != 0 {
			t.Fatalf("superseded Refresh A overwrote activeRootChildren[root]: len=%d, want 0", activeChildren)
		}
	}

	t.Run("fresh_parent_superseded_during_child_lookup", func(t *testing.T) {
		runChildBarrierCase(t, false)
	})
	t.Run("cached_parent_superseded_during_child_lookup", func(t *testing.T) {
		runChildBarrierCase(t, true)
	})

	t.Run("syncOnce_discards_superseded_root_before_onNodes", func(t *testing.T) {
		priv1, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		priv2, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		r1Domain := "synconce-r1.trondisco.test"
		r2Domain := "synconce-r2.trondisco.test"
		r1URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv1.PublicKey)) + "@" + r1Domain
		r2URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv2.PublicKey)) + "@" + r2Domain
		emptyBranch := BranchPrefix
		emptyHash := EntryHash(emptyBranch)

		r1Nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.49.30"), Port: 18888, NodeId: make([]byte, 64)})
		r1Nodes49Hash := EntryHash(r1Nodes49)
		r1Nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.50.30"), Port: 18888, NodeId: make([]byte, 64)})
		r1Nodes50Hash := EntryHash(r1Nodes50)
		r2Nodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.2.30"), Port: 18888, NodeId: make([]byte, 64)})
		r2NodesHash := EntryHash(r2Nodes)

		r2Entered := make(chan struct{})
		releaseR2 := make(chan struct{})
		var paused atomic.Bool
		var releaseOnce sync.Once
		unblockR2 := func() { releaseOnce.Do(func() { close(releaseR2) }) }
		defer unblockR2()

		res := &controlledOverlapResolver{
			records: map[string][]string{
				r1Domain:                       {makeSignedRootRecord(t, priv1, r1Nodes49Hash, emptyHash, 49)},
				r1Nodes49Hash + "." + r1Domain: {r1Nodes49},
				r1Nodes50Hash + "." + r1Domain: {r1Nodes50},
				emptyHash + "." + r1Domain:     {emptyBranch},
				r2Domain:                       {makeSignedRootRecord(t, priv2, r2NodesHash, emptyHash, 1)},
				r2NodesHash + "." + r2Domain:   {r2Nodes},
				emptyHash + "." + r2Domain:     {emptyBranch},
			},
			onQuery: func(name string) {
				if name == r2Domain && paused.CompareAndSwap(false, true) {
					close(r2Entered)
					<-releaseR2
				}
			},
		}

		var gotMu sync.Mutex
		var delivered []string
		client := NewClient([]string{r1URL, r2URL}, false, func(addrs []string) {
			gotMu.Lock()
			delivered = append(delivered, addrs...)
			gotMu.Unlock()
		})
		client.resolver = res

		syncOnceDone := make(chan struct{})
		go func() {
			defer close(syncOnceDone)
			client.syncOnce()
		}()

		// Wait until syncOnce has finished root1 (seq=49) and paused on root2.
		select {
		case <-r2Entered:
		case <-time.After(time.Second):
			t.Fatal("syncOnce never reached root2 lookup after completing root1")
		}

		// Supersede root1 to seq=50 via concurrent SyncTree while syncOnce is paused.
		res.mu.Lock()
		res.records[r1Domain] = []string{makeSignedRootRecord(t, priv1, r1Nodes50Hash, emptyHash, 50)}
		res.mu.Unlock()
		if _, err := client.SyncTree(context.Background(), r1URL); err != nil {
			t.Fatalf("concurrent SyncTree(root1 seq=50) failed: %v", err)
		}

		unblockR2()
		select {
		case <-syncOnceDone:
		case <-time.After(time.Second):
			t.Fatal("syncOnce did not finish after releasing root2")
		}

		gotMu.Lock()
		got := append([]string(nil), delivered...)
		gotMu.Unlock()
		if len(got) != 1 || got[0] != "198.51.2.30:18888" {
			t.Fatalf("syncOnce delivered %v to onNodes, want only [198.51.2.30:18888] (must discard superseded root1 seq=49)", got)
		}
	})
}

// NET-36 (Round-5 Finding #1): Transient DNS failure on an intermediate tree P
// (R0 -> P -> G@50) followed by R1/R2 rotating 62 fresh children must preserve
// grandchild G's rollback watermark (even when G has the lexically smallest key)
// so when P recovers with G@49 < 50 it is rejected; once P authoritatively drops
// G on a later complete sync, G is removed from activeRootChildren.
func TestDNSClientPartialTraversalPreservesGrandchildRollbackProtection(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	res := make(mockTXTResolver)

	type treeSpec struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
		ip        string
	}
	makeTree := func(domain, ip string, seq int32) treeSpec {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		nodesRec := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(ip), Port: 18888, NodeId: make([]byte, 64)})
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}
		res[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, emptyHash, seq)}
		return treeSpec{
			priv:      priv,
			domain:    domain,
			url:       url,
			key:       canonicalTreeKey(l),
			nodesHash: nodesHash,
			ip:        ip,
		}
	}
	attachLinks := func(parent treeSpec, children []treeSpec, seq int32) {
		if len(children) == 0 {
			res[parent.domain] = []string{makeSignedRootRecord(t, parent.priv, parent.nodesHash, emptyHash, seq)}
			return
		}
		var hashes []string
		for _, ch := range children {
			lh := EntryHash(ch.url)
			res[lh+"."+parent.domain] = []string{ch.url}
			hashes = append(hashes, lh)
		}
		lBranch := BranchPrefix + strings.Join(hashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+parent.domain] = []string{lBranch}
		res[parent.domain] = []string{makeSignedRootRecord(t, parent.priv, parent.nodesHash, lBranchHash, seq)}
	}

	// Build 93 linked trees and sort by key so grandchild G has the lexically smallest key.
	pool := make([]treeSpec, 0, 93)
	for i := 0; i < 93; i++ {
		pool = append(pool, makeTree(
			fmt.Sprintf("nested-g1-%03d.trondisco.test", i),
			fmt.Sprintf("198.51.31.%d", i+1),
			50,
		))
	}
	sort.Slice(pool, func(i, j int) bool { return pool[i].key < pool[j].key })

	grandchildG := pool[0] // lexically smallest key of all 93 trees!
	intermP := pool[1]
	r0Other := pool[2:31] // 29 other direct children of R0 -> R0 has P + G + 29 = 31 linked trees
	r1Gen1 := pool[31:62] // 31 linked trees
	r2Gen1 := pool[62:93] // 31 linked trees

	attachLinks(intermP, []treeSpec{grandchildG}, 50)

	var roots [3]treeSpec
	var rootURLs []string
	for r := 0; r < 3; r++ {
		roots[r] = makeTree(fmt.Sprintf("nested-root-%d.trondisco.test", r), fmt.Sprintf("198.51.30.%d", r+1), 10)
		rootURLs = append(rootURLs, roots[r].url)
	}
	r0Direct := append([]treeSpec{intermP}, r0Other...)
	attachLinks(roots[0], r0Direct, 10)
	attachLinks(roots[1], r1Gen1, 10)
	attachLinks(roots[2], r2Gen1, 10)

	var deliveredMu sync.Mutex
	var lastDelivered []string
	client := NewClient(rootURLs, false, func(addrs []string) {
		deliveredMu.Lock()
		lastDelivered = append([]string(nil), addrs...)
		deliveredMu.Unlock()
	})
	client.resolver = res

	// Gen 1: all 93 linked trees (including R0 -> P -> G@50) establish seq=50.
	client.syncOnce()
	client.mu.Lock()
	if wm, ok := client.seqWatermarks[grandchildG.key]; !ok || wm.seq != 50 {
		client.mu.Unlock()
		t.Fatalf("gen1 grandchild G watermark = (%+v, %v), want seq=50", wm, ok)
	}
	client.mu.Unlock()

	// Gen 2: P transiently fails DNS resolution while R0 stays unchanged and
	// R1 + R2 rotate to 62 brand-new children.
	savedPRoot := res[intermP.domain]
	delete(res, intermP.domain)
	newR1 := make([]treeSpec, 31)
	newR2 := make([]treeSpec, 31)
	for i := 0; i < 31; i++ {
		newR1[i] = makeTree(fmt.Sprintf("nested-g2-r1-%02d.trondisco.test", i), fmt.Sprintf("198.51.32.%d", i+1), 50)
		newR2[i] = makeTree(fmt.Sprintf("nested-g2-r2-%02d.trondisco.test", i), fmt.Sprintf("198.51.33.%d", i+1), 50)
	}
	attachLinks(roots[1], newR1, 11)
	attachLinks(roots[2], newR2, 11)

	deliveredMu.Lock()
	lastDelivered = nil
	deliveredMu.Unlock()
	client.syncOnce()

	deliveredMu.Lock()
	gen2Set := make(map[string]struct{}, len(lastDelivered))
	for _, addr := range lastDelivered {
		gen2Set[addr] = struct{}{}
	}
	deliveredMu.Unlock()
	for i, ch := range newR1 {
		if _, ok := gen2Set[ch.ip+":18888"]; !ok {
			t.Fatalf("gen2 syncOnce did not deliver newR1[%d] (%s:18888)", i, ch.ip)
		}
	}
	for i, ch := range newR2 {
		if _, ok := gen2Set[ch.ip+":18888"]; !ok {
			t.Fatalf("gen2 syncOnce did not deliver newR2[%d] (%s:18888)", i, ch.ip)
		}
	}

	client.mu.Lock()
	_, gProtected := client.activeRootChildren[roots[0].key][grandchildG.key]
	gWM, hasGWM := client.seqWatermarks[grandchildG.key]
	client.mu.Unlock()
	if !gProtected {
		t.Fatal("transient failure of P dropped grandchild G from activeRootChildren[R0]")
	}
	if !hasGWM || gWM.seq != 50 {
		t.Fatalf("grandchild G lost seq=50 watermark during R1/R2 rotation: has=%v seq=%d", hasGWM, gWM.seq)
	}

	// Gen 3: P recovers, and G presents rolled-back seq=49 < 50 with a poisoned IP.
	res[intermP.domain] = savedPRoot
	poisonIP := "198.51.248.77"
	poisonNodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(poisonIP), Port: 18888, NodeId: make([]byte, 64)})
	poisonNodesHash := EntryHash(poisonNodes)
	res[poisonNodesHash+"."+grandchildG.domain] = []string{poisonNodes}
	res[grandchildG.domain] = []string{makeSignedRootRecord(t, grandchildG.priv, poisonNodesHash, emptyHash, 49)}

	deliveredMu.Lock()
	lastDelivered = nil
	deliveredMu.Unlock()
	client.syncOnce()

	deliveredMu.Lock()
	gen3Set := make(map[string]struct{}, len(lastDelivered))
	for _, addr := range lastDelivered {
		gen3Set[addr] = struct{}{}
	}
	deliveredMu.Unlock()
	if _, ok := gen3Set[intermP.ip+":18888"]; !ok {
		t.Fatalf("gen3 syncOnce did not deliver recovered intermediate P (%s:18888)", intermP.ip)
	}
	if _, poisoned := gen3Set[poisonIP+":18888"]; poisoned {
		t.Fatalf("gen3 syncOnce accepted rolled-back grandchild G@49 (%s:18888)", poisonIP)
	}
	if _, err := client.SyncTree(context.Background(), grandchildG.url); err == nil {
		t.Fatal("expected direct SyncTree on recovered grandchild G to reject seq=49 < 50")
	}

	// Gen 4: P resolves completely at seq=51 with empty links (legitimately unlinking G)
	// -> G must now be removed from activeRootChildren[R0].
	attachLinks(intermP, nil, 51)
	client.syncOnce()
	client.mu.Lock()
	_, stillProtected := client.activeRootChildren[roots[0].key][grandchildG.key]
	client.mu.Unlock()
	if stillProtected {
		t.Fatal("grandchild G remained in activeRootChildren[R0] after P authoritatively dropped its link")
	}
}

// NET-36 (Round-5 Finding #2): Three-root overlapping configured-root rotations
// where A rotates R0 (A_0..A_30) and pauses before A_30 while B rotates R1 and
// C rotates R2 to completion must restore and preserve seq=50 watermarks for ALL
// 31 committed children of R0 (as well as R1 and R2) with zero leaked pins.
func TestDNSClientOverlappingConfiguredRootRotationsPreserveAllWatermarks(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	records := make(map[string][]string)

	type treeSpec struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
	}
	makeTree := func(domain, ip string, seq int32) treeSpec {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		nodesRec := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(ip), Port: 18888, NodeId: make([]byte, 64)})
		nodesHash := EntryHash(nodesRec)
		records[nodesHash+"."+domain] = []string{nodesRec}
		records[emptyHash+"."+domain] = []string{emptyBranch}
		records[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, emptyHash, seq)}
		return treeSpec{
			priv:      priv,
			domain:    domain,
			url:       url,
			key:       canonicalTreeKey(l),
			nodesHash: nodesHash,
		}
	}
	attachLinks := func(parent treeSpec, children []treeSpec, seq int32) {
		var hashes []string
		for _, ch := range children {
			lh := EntryHash(ch.url)
			records[lh+"."+parent.domain] = []string{ch.url}
			hashes = append(hashes, lh)
		}
		lBranch := BranchPrefix + strings.Join(hashes, ",")
		lBranchHash := EntryHash(lBranch)
		records[lBranchHash+"."+parent.domain] = []string{lBranch}
		records[parent.domain] = []string{makeSignedRootRecord(t, parent.priv, parent.nodesHash, lBranchHash, seq)}
	}

	var roots [3]treeSpec
	var rootURLs []string
	for r := 0; r < 3; r++ {
		roots[r] = makeTree(fmt.Sprintf("ovrot-root-%d.trondisco.test", r), fmt.Sprintf("198.51.40.%d", r+1), 10)
		rootURLs = append(rootURLs, roots[r].url)
		var g1 []treeSpec
		for k := 0; k < 31; k++ {
			g1 = append(g1, makeTree(fmt.Sprintf("ovrot-g1-r%d-c%02d.trondisco.test", r, k), fmt.Sprintf("198.51.%d.%d", 41+r, k+1), 50))
		}
		attachLinks(roots[r], g1, 10)
	}

	// Build 93 gen-2 replacement children sorted by key so A's 31 children sort
	// lexically FIRST (maximizing eviction pressure on A's staged children during B & C).
	g2Pool := make([]treeSpec, 0, 93)
	for i := 0; i < 93; i++ {
		g2Pool = append(g2Pool, makeTree(fmt.Sprintf("ovrot-g2-%03d.trondisco.test", i), fmt.Sprintf("198.51.45.%d", i+1), 50))
	}
	sort.Slice(g2Pool, func(i, j int) bool { return g2Pool[i].key < g2Pool[j].key })
	childrenA := g2Pool[0:31]
	childrenB := g2Pool[31:62]
	childrenC := g2Pool[62:93]

	res := &controlledOverlapResolver{records: records}
	client := NewClient(rootURLs, false, nil)
	client.resolver = res

	// Gen 1: populate all 3 roots with 93 active children.
	client.syncOnce()

	// Prepare gen-2 rotation for all 3 roots.
	res.mu.Lock()
	attachLinks(roots[0], childrenA, 11)
	attachLinks(roots[1], childrenB, 11)
	attachLinks(roots[2], childrenC, 11)
	res.mu.Unlock()

	// Pause Goroutine A on its 31st child (childrenA[30]) after A_0..A_29 have published.
	aPausedCh := make(chan struct{})
	releaseA := make(chan struct{})
	var pausedA atomic.Bool
	var releaseOnce sync.Once
	unblockA := func() { releaseOnce.Do(func() { close(releaseA) }) }
	defer unblockA()

	res.onQuery = func(name string) {
		if name == childrenA[30].domain && pausedA.CompareAndSwap(false, true) {
			close(aPausedCh)
			<-releaseA
		}
	}

	errACh := make(chan error, 1)
	go func() {
		_, err := client.SyncTree(context.Background(), roots[0].url)
		errACh <- err
	}()
	select {
	case <-aPausedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Goroutine A never paused on child 31")
	}

	// While A is paused, rotate R1 (B) and R2 (C) to completion.
	if _, err := client.SyncTree(context.Background(), roots[1].url); err != nil {
		t.Fatalf("Goroutine B rotation failed: %v", err)
	}
	if _, err := client.SyncTree(context.Background(), roots[2].url); err != nil {
		t.Fatalf("Goroutine C rotation failed: %v", err)
	}

	// Confirm genuine eviction pressure evicted some of A's un-committed staged
	// children from seqWatermarks while A was paused, AND verify pinnedSeq
	// preserves seq=50 and rejects a mid-pause seq=49 rollback on an evicted child.
	client.mu.Lock()
	evictedMidPause := 0
	var evictedSample *treeSpec
	for i := 0; i < 30; i++ {
		if _, inWM := client.seqWatermarks[childrenA[i].key]; !inWM {
			evictedMidPause++
			if evictedSample == nil {
				ch := childrenA[i]
				evictedSample = &ch
			}
			pe := client.pinnedSeq[childrenA[i].key]
			if pe == nil || !pe.hasSeq || pe.seq != 50 {
				client.mu.Unlock()
				t.Fatalf("mid-pause evicted child %d missing pinnedSeq=50: %+v", i, pe)
			}
		}
	}
	client.mu.Unlock()
	if evictedMidPause == 0 || evictedSample == nil {
		t.Fatal("expected B/C rotations to evict some of A's staged children mid-pause to exercise restoration")
	}

	// Mid-pause rollback check on the evicted child (pinned solely via pinnedSeq):
	res.mu.Lock()
	savedSampleRoot := res.records[evictedSample.domain]
	res.records[evictedSample.domain] = []string{makeSignedRootRecord(t, evictedSample.priv, evictedSample.nodesHash, emptyHash, 49)}
	res.mu.Unlock()
	if _, err := client.SyncTree(context.Background(), evictedSample.url); err == nil {
		t.Fatal("expected mid-pause rollback seq=49 < 50 on evicted staged child to be rejected via pinnedSeq")
	}
	res.mu.Lock()
	res.records[evictedSample.domain] = savedSampleRoot
	res.mu.Unlock()

	// Release A to complete child 31 and commit R0's active set.
	unblockA()
	if err := <-errACh; err != nil {
		t.Fatalf("Goroutine A rotation failed: %v", err)
	}

	client.mu.Lock()
	pinsLeft := len(client.pinnedSeq)
	stateLen := len(client.treeState)
	wmLen := len(client.seqWatermarks)
	for i, ch := range g2Pool {
		wm, ok := client.seqWatermarks[ch.key]
		if !ok || wm.seq != 50 {
			client.mu.Unlock()
			t.Fatalf("committed gen-2 child %d (%s) missing watermark after overlapping rotation: ok=%v seq=%d", i, ch.domain, ok, wm.seq)
		}
	}
	client.mu.Unlock()
	if pinsLeft != 0 {
		t.Fatalf("pinnedSeq leaked %d entries after overlapping rotation", pinsLeft)
	}
	if stateLen > maxTreeStateEntries {
		t.Fatalf("len(treeState) = %d, want <= %d", stateLen, maxTreeStateEntries)
	}
	if wmLen > maxSeqWatermarkEntries {
		t.Fatalf("len(seqWatermarks) = %d, want <= %d", wmLen, maxSeqWatermarkEntries)
	}

	// Directly revisit childrenA[0] (one of the mid-pause evicted children) with seq=49 < 50: MUST reject!
	res.mu.Lock()
	res.records[childrenA[0].domain] = []string{makeSignedRootRecord(t, childrenA[0].priv, childrenA[0].nodesHash, emptyHash, 49)}
	res.mu.Unlock()
	if _, err := client.SyncTree(context.Background(), childrenA[0].url); err == nil {
		t.Fatal("expected rollback rejection seq=49 < 50 on A's committed child after overlapping rotation")
	}
}

// NET-36 (Round-5 Finding #3): Even when a linked tree C is superseded 49 -> 50
// AND 4 disjoint 32-tree non-configured traversals evict BOTH treeState[C] and
// seqWatermarks[C] while Refresh A is paused (inside walkSubtree OR inside C's
// linked-child lookup, via either SyncTree or syncOnce), pinned sequence
// provenance rejects/drops the superseded seq=49 results with zero leaked pins.
func TestDNSClientSupersededProvenanceRejectedAfterFullEvictionPressure(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)

	runDisjointEvictionWaves := func(t *testing.T, client *Client, res *controlledOverlapResolver, prefix string) {
		t.Helper()
		for w := 0; w < 4; w++ {
			privR, err := ethcrypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			rDomain := fmt.Sprintf("%s-evict-w%d.trondisco.test", prefix, w)
			rURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privR.PublicKey)) + "@" + rDomain
			rNodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(fmt.Sprintf("198.51.%d.1", 160+w)), Port: 18888, NodeId: make([]byte, 64)})
			rNodesHash := EntryHash(rNodes)

			res.mu.Lock()
			res.records[rNodesHash+"."+rDomain] = []string{rNodes}
			res.records[emptyHash+"."+rDomain] = []string{emptyBranch}
			var lHashes []string
			for k := 0; k < 31; k++ {
				privC, err := ethcrypto.GenerateKey()
				if err != nil {
					res.mu.Unlock()
					t.Fatal(err)
				}
				cDomain := fmt.Sprintf("%s-evict-w%d-c%02d.trondisco.test", prefix, w, k)
				cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
				cNodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(fmt.Sprintf("198.51.%d.%d", 170+w, k+1)), Port: 18888, NodeId: make([]byte, 64)})
				cNodesHash := EntryHash(cNodes)
				res.records[cDomain] = []string{makeSignedRootRecord(t, privC, cNodesHash, emptyHash, 1)}
				res.records[cNodesHash+"."+cDomain] = []string{cNodes}
				res.records[emptyHash+"."+cDomain] = []string{emptyBranch}
				lh := EntryHash(cURL)
				res.records[lh+"."+rDomain] = []string{cURL}
				lHashes = append(lHashes, lh)
			}
			lBranch := BranchPrefix + strings.Join(lHashes, ",")
			lBranchHash := EntryHash(lBranch)
			res.records[lBranchHash+"."+rDomain] = []string{lBranch}
			res.records[rDomain] = []string{makeSignedRootRecord(t, privR, rNodesHash, lBranchHash, 1)}
			res.mu.Unlock()

			nodes, err := client.SyncTree(context.Background(), rURL)
			if err != nil {
				t.Fatalf("eviction wave %d failed: %v", w, err)
			}
			if len(nodes) != maxTreesPerSync {
				t.Fatalf("eviction wave %d returned %d nodes, want %d", w, len(nodes), maxTreesPerSync)
			}
		}
	}

	t.Run("SyncTree_paused_in_walkSubtree_after_eviction", func(t *testing.T) {
		privC, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		cDomain := "evict-walk-c.trondisco.test"
		cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
		lC, _ := ParseLinkEntry(cURL)
		cKey := canonicalTreeKey(lC)

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.81.49"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.81.50"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)

		entered := make(chan struct{})
		release := make(chan struct{})
		var paused atomic.Bool
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		defer unblock()

		res := &controlledOverlapResolver{
			records: map[string][]string{
				cDomain:                     {makeSignedRootRecord(t, privC, nodes49Hash, emptyHash, 49)},
				nodes49Hash + "." + cDomain: {nodes49},
				nodes50Hash + "." + cDomain: {nodes50},
				emptyHash + "." + cDomain:   {emptyBranch},
			},
			onQuery: func(name string) {
				if name == nodes49Hash+"."+cDomain && paused.CompareAndSwap(false, true) {
					close(entered)
					<-release
				}
			},
		}

		client := NewClient(nil, false, nil)
		client.resolver = res

		type syncRes struct {
			nodes []DNSNode
			err   error
		}
		resACh := make(chan syncRes, 1)
		go func() {
			nodes, err := client.SyncTree(context.Background(), cURL)
			resACh <- syncRes{nodes: nodes, err: err}
		}()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("Refresh A never paused in walkSubtree")
		}

		// Supersede C to seq=50 and evict BOTH treeState[C] and seqWatermarks[C].
		res.mu.Lock()
		res.records[cDomain] = []string{makeSignedRootRecord(t, privC, nodes50Hash, emptyHash, 50)}
		res.mu.Unlock()
		if _, err := client.SyncTree(context.Background(), cURL); err != nil {
			t.Fatalf("Refresh B (C@50) failed: %v", err)
		}
		runDisjointEvictionWaves(t, client, res, "walk")

		client.mu.Lock()
		_, inState := client.treeState[cKey]
		_, inWM := client.seqWatermarks[cKey]
		client.mu.Unlock()
		if inState || inWM {
			t.Fatalf("expected C to be evicted from both treeState and seqWatermarks before resume (inState=%v inWM=%v)", inState, inWM)
		}

		unblock()
		rA := <-resACh
		if rA.err == nil {
			t.Fatalf("expected superseded C@49 walk to fail after full eviction pressure, got nodes=%+v", rA.nodes)
		}
		if len(rA.nodes) != 0 {
			t.Fatalf("superseded C@49 returned %d obsolete nodes, want 0", len(rA.nodes))
		}
		client.mu.Lock()
		pinsLeft := len(client.pinnedSeq)
		client.mu.Unlock()
		if pinsLeft != 0 {
			t.Fatalf("pinnedSeq leaked %d entries", pinsLeft)
		}
	})

	runLinkedChildEvictionCase := func(t *testing.T, viaSyncOnce bool) {
		privR, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		privR2, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		privC, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		privG, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}

		prefix := "synctree"
		if viaSyncOnce {
			prefix = "synconce"
		}
		rDomain := prefix + "-evict-r.trondisco.test"
		rURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privR.PublicKey)) + "@" + rDomain
		r2Domain := prefix + "-evict-r2.trondisco.test"
		r2URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privR2.PublicKey)) + "@" + r2Domain
		cDomain := prefix + "-evict-c.trondisco.test"
		cURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privC.PublicKey)) + "@" + cDomain
		lC, _ := ParseLinkEntry(cURL)
		cKey := canonicalTreeKey(lC)
		gDomain := prefix + "-evict-g.trondisco.test"
		gURL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privG.PublicKey)) + "@" + gDomain

		rNodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.82.1"), Port: 18888, NodeId: make([]byte, 64)})
		rNodesHash := EntryHash(rNodes)
		r2Nodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.82.2"), Port: 18888, NodeId: make([]byte, 64)})
		r2NodesHash := EntryHash(r2Nodes)
		cNodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.82.49"), Port: 18888, NodeId: make([]byte, 64)})
		cNodes49Hash := EntryHash(cNodes49)
		cNodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.82.50"), Port: 18888, NodeId: make([]byte, 64)})
		cNodes50Hash := EntryHash(cNodes50)
		gNodes := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.82.99"), Port: 18888, NodeId: make([]byte, 64)})
		gNodesHash := EntryHash(gNodes)

		cLinkHash := EntryHash(cURL)
		rLBranch := BranchPrefix + cLinkHash
		rLBranchHash := EntryHash(rLBranch)

		gLinkHash := EntryHash(gURL)
		cLBranch49 := BranchPrefix + gLinkHash
		cLBranch49Hash := EntryHash(cLBranch49)

		entered := make(chan struct{})
		release := make(chan struct{})
		var paused atomic.Bool
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		defer unblock()

		res := &controlledOverlapResolver{
			records: map[string][]string{
				rDomain:                        {makeSignedRootRecord(t, privR, rNodesHash, rLBranchHash, 10)},
				rNodesHash + "." + rDomain:     {rNodes},
				rLBranchHash + "." + rDomain:   {rLBranch},
				cLinkHash + "." + rDomain:      {cURL},
				emptyHash + "." + rDomain:      {emptyBranch},
				r2Domain:                       {makeSignedRootRecord(t, privR2, r2NodesHash, emptyHash, 10)},
				r2NodesHash + "." + r2Domain:   {r2Nodes},
				emptyHash + "." + r2Domain:     {emptyBranch},
				cDomain:                        {makeSignedRootRecord(t, privC, cNodes49Hash, cLBranch49Hash, 49)},
				cNodes49Hash + "." + cDomain:   {cNodes49},
				cNodes50Hash + "." + cDomain:   {cNodes50},
				cLBranch49Hash + "." + cDomain: {cLBranch49},
				gLinkHash + "." + cDomain:      {gURL},
				emptyHash + "." + cDomain:      {emptyBranch},
				gDomain:                        {makeSignedRootRecord(t, privG, gNodesHash, emptyHash, 1)},
				gNodesHash + "." + gDomain:     {gNodes},
				emptyHash + "." + gDomain:      {emptyBranch},
			},
			onQuery: func(name string) {
				if name == gDomain && paused.CompareAndSwap(false, true) {
					close(entered)
					<-release
				}
			},
		}

		var gotMu sync.Mutex
		var delivered []string
		client := NewClient([]string{rURL, r2URL}, false, func(addrs []string) {
			gotMu.Lock()
			delivered = append(delivered, addrs...)
			gotMu.Unlock()
		})
		client.resolver = res

		type syncRes struct {
			nodes []DNSNode
			err   error
		}
		resACh := make(chan syncRes, 1)
		syncOnceDone := make(chan struct{})
		if viaSyncOnce {
			go func() {
				defer close(syncOnceDone)
				client.syncOnce()
			}()
		} else {
			go func() {
				nodes, err := client.SyncTree(context.Background(), rURL)
				resACh <- syncRes{nodes: nodes, err: err}
			}()
		}

		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatalf("%s: Refresh A never paused inside linked grandchild G lookup", prefix)
		}

		// Supersede linked tree C from 49 -> 50 (removing G) and evict BOTH
		// treeState[C] and seqWatermarks[C] via 4 disjoint 32-tree traversals.
		res.mu.Lock()
		res.records[cDomain] = []string{makeSignedRootRecord(t, privC, cNodes50Hash, emptyHash, 50)}
		res.mu.Unlock()
		if _, err := client.SyncTree(context.Background(), cURL); err != nil {
			t.Fatalf("%s: Refresh B (C@50) failed: %v", prefix, err)
		}
		runDisjointEvictionWaves(t, client, res, prefix)

		client.mu.Lock()
		_, inState := client.treeState[cKey]
		_, inWM := client.seqWatermarks[cKey]
		client.mu.Unlock()
		if inState || inWM {
			t.Fatalf("%s: expected C to be evicted from both treeState and seqWatermarks before resume (inState=%v inWM=%v)", prefix, inState, inWM)
		}

		unblock()
		if viaSyncOnce {
			select {
			case <-syncOnceDone:
			case <-time.After(2 * time.Second):
				t.Fatal("syncOnce did not complete after unblocking G")
			}
			gotMu.Lock()
			got := append([]string(nil), delivered...)
			gotMu.Unlock()
			if len(got) != 1 || got[0] != "198.51.82.2:18888" {
				t.Fatalf("syncOnce delivered %v, want only healthy r2 [198.51.82.2:18888] (must reject superseded R->C@49->G after eviction)", got)
			}
		} else {
			rA := <-resACh
			if rA.err == nil {
				t.Fatalf("expected SyncTree(R->C@49->G) to fail after C@50 + full eviction, got nodes=%+v", rA.nodes)
			}
			if len(rA.nodes) != 0 {
				t.Fatalf("superseded SyncTree returned %d obsolete nodes, want 0", len(rA.nodes))
			}
		}

		client.mu.Lock()
		pinsLeft := len(client.pinnedSeq)
		client.mu.Unlock()
		if pinsLeft != 0 {
			t.Fatalf("%s: pinnedSeq leaked %d entries", prefix, pinsLeft)
		}
	}

	t.Run("SyncTree_paused_in_linked_child_after_eviction", func(t *testing.T) {
		runLinkedChildEvictionCase(t, false)
	})
	t.Run("syncOnce_paused_in_linked_child_after_eviction", func(t *testing.T) {
		runLinkedChildEvictionCase(t, true)
	})
}

// NET-36 (Round-6 Finding #1a): Multiple failing intermediate parents sharing
// previously verified descendants must charge the 31-descendant carry budget
// only once per unique descendant (never dropping any unique shared descendant).
func TestDNSClientSharedDescendantsChargeUniqueCarryBudget(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	res := make(mockTXTResolver)

	type treeSpec struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
	}
	makeTree := func(domain, ip string, seq int32) treeSpec {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		nodesRec := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(ip), Port: 18888, NodeId: make([]byte, 64)})
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}
		res[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, emptyHash, seq)}
		return treeSpec{priv: priv, domain: domain, url: url, key: canonicalTreeKey(l), nodesHash: nodesHash}
	}
	attachLinks := func(parent treeSpec, children []treeSpec, seq int32) {
		var hashes []string
		for _, ch := range children {
			lh := EntryHash(ch.url)
			res[lh+"."+parent.domain] = []string{ch.url}
			hashes = append(hashes, lh)
		}
		lBranch := BranchPrefix + strings.Join(hashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+parent.domain] = []string{lBranch}
		res[parent.domain] = []string{makeSignedRootRecord(t, parent.priv, parent.nodesHash, lBranchHash, seq)}
	}

	// Build 13 unique grandchildren (10 shared by all 4 parents + 3 extra on parent 3 = 43 edges > 31 carry cap).
	gPool := make([]treeSpec, 13)
	for i := range gPool {
		gPool[i] = makeTree(fmt.Sprintf("shared-g-%02d.trondisco.test", i), fmt.Sprintf("198.51.180.%d", i+1), 50)
	}
	parents := make([]treeSpec, 4)
	for i := range parents {
		parents[i] = makeTree(fmt.Sprintf("shared-p-%02d.trondisco.test", i), fmt.Sprintf("198.51.181.%d", i+1), 50)
		if i < 3 {
			attachLinks(parents[i], gPool[:10], 50)
		} else {
			attachLinks(parents[i], gPool[:13], 50)
		}
	}

	var roots [3]treeSpec
	var rootURLs []string
	for r := 0; r < 3; r++ {
		roots[r] = makeTree(fmt.Sprintf("shared-root-%d.trondisco.test", r), fmt.Sprintf("198.51.182.%d", r+1), 10)
		rootURLs = append(rootURLs, roots[r].url)
	}
	attachLinks(roots[0], parents, 10)
	for r := 1; r <= 2; r++ {
		kids := make([]treeSpec, 31)
		for k := range kids {
			kids[k] = makeTree(fmt.Sprintf("shared-g1-r%d-c%02d.trondisco.test", r, k), fmt.Sprintf("198.51.%d.%d", 183+r, k+1), 50)
		}
		attachLinks(roots[r], kids, 10)
	}

	client := NewClient(rootURLs, false, nil)
	client.resolver = res
	client.syncOnce()

	// Gen 2: all 4 intermediate parents P0..P3 fail transiently while R1 & R2 rotate 62 fresh children.
	for _, p := range parents {
		delete(res, p.domain)
	}
	for r := 1; r <= 2; r++ {
		kids := make([]treeSpec, 31)
		for k := range kids {
			kids[k] = makeTree(fmt.Sprintf("shared-g2-r%d-c%02d.trondisco.test", r, k), fmt.Sprintf("198.51.%d.%d", 186+r, k+1), 50)
		}
		attachLinks(roots[r], kids, 11)
	}
	client.syncOnce()

	client.mu.Lock()
	for i, g := range gPool {
		if _, ok := client.activeRootChildren[roots[0].key][g.key]; !ok {
			client.mu.Unlock()
			t.Fatalf("shared grandchild %d (%s) dropped from activeRootChildren[R0] due to duplicate carry count", i, g.domain)
		}
		if wm, ok := client.seqWatermarks[g.key]; !ok || wm.seq != 50 {
			client.mu.Unlock()
			t.Fatalf("shared grandchild %d lost seq=50 watermark: ok=%v seq=%d", i, ok, wm.seq)
		}
	}
	client.mu.Unlock()

	// Verify the last extra grandchild G12 (reached only after 30 duplicate edges!) rejects rollback seq=49.
	g12 := gPool[12]
	res[g12.domain] = []string{makeSignedRootRecord(t, g12.priv, g12.nodesHash, emptyHash, 49)}
	if _, err := client.SyncTree(context.Background(), g12.url); err == nil {
		t.Fatal("expected shared grandchild G12 to reject rollback seq=49 < 50")
	}
}

// NET-36 (Round-6 Finding #1b): Truncated links subtree (linksTruncated == true)
// must preserve previously verified unreached children via partialEdges + prevEdges
// carry-over across intervening rotation pressure.
func TestDNSClientTruncatedLinksSubtreePreservesUnreachedChildren(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	res := make(mockTXTResolver)

	type treeSpec struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
	}
	makeTree := func(domain, ip string, seq int32) treeSpec {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		nodesRec := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(ip), Port: 18888, NodeId: make([]byte, 64)})
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}
		res[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, emptyHash, seq)}
		return treeSpec{priv: priv, domain: domain, url: url, key: canonicalTreeKey(l), nodesHash: nodesHash}
	}
	attachLinks := func(parent treeSpec, children []treeSpec, seq int32) {
		var hashes []string
		for _, ch := range children {
			lh := EntryHash(ch.url)
			res[lh+"."+parent.domain] = []string{ch.url}
			hashes = append(hashes, lh)
		}
		lBranch := BranchPrefix + strings.Join(hashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+parent.domain] = []string{lBranch}
		res[parent.domain] = []string{makeSignedRootRecord(t, parent.priv, parent.nodesHash, lBranchHash, seq)}
	}

	// Gen 1: 3 configured roots, 93 active children total (R0 has cKeep, cUnreached,
	// plus 29 other children) so Gen 2 exceeds maxSeqWatermarkEntries (128).
	r0Gen1Pool := make([]treeSpec, 31)
	for i := range r0Gen1Pool {
		r0Gen1Pool[i] = makeTree(fmt.Sprintf("trunclink-r0-c%02d.trondisco.test", i), fmt.Sprintf("198.51.190.%d", i+1), 50)
	}
	sort.Slice(r0Gen1Pool, func(i, j int) bool { return r0Gen1Pool[i].key < r0Gen1Pool[j].key })
	cUnreached := r0Gen1Pool[0] // lexically smallest!
	cKeep := r0Gen1Pool[1]
	r0Gen1Ordered := append([]treeSpec{cKeep}, r0Gen1Pool[2:]...)
	r0Gen1Ordered = append(r0Gen1Ordered, cUnreached)

	var roots [3]treeSpec
	var rootURLs []string
	for r := 0; r < 3; r++ {
		roots[r] = makeTree(fmt.Sprintf("trunclink-root-%d.trondisco.test", r), fmt.Sprintf("198.51.191.%d", r+1), 10)
		rootURLs = append(rootURLs, roots[r].url)
	}
	attachLinks(roots[0], r0Gen1Ordered, 10)
	for r := 1; r <= 2; r++ {
		kids := make([]treeSpec, 31)
		for k := range kids {
			kids[k] = makeTree(fmt.Sprintf("trunclink-g1-r%d-c%02d.trondisco.test", r, k), fmt.Sprintf("198.51.%d.%d", 192+r, k+1), 50)
		}
		attachLinks(roots[r], kids, 10)
	}

	client := NewClient(rootURLs, false, nil)
	client.resolver = res
	client.syncOnce()

	// Gen 2: R0's LRoot becomes a >1024-entry link subtree (1 top + 65 mid + 1105 leaf links = 1171 > maxSubtreeVisits)
	// placing cKeep at (0,0), a brand-new valid child cNewPartial at (0,1) BEFORE the
	// 1024-visit cutoff, and cUnreached at (64,16) PAST the cutoff.
	cNewPartial := makeTree("trunclink-new-partial.trondisco.test", "198.51.190.200", 50)
	var midHashes []string
	cKeepHash := EntryHash(cKeep.url)
	res[cKeepHash+"."+roots[0].domain] = []string{cKeep.url}
	cNewPartialHash := EntryHash(cNewPartial.url)
	res[cNewPartialHash+"."+roots[0].domain] = []string{cNewPartial.url}
	cUnreachedHash := EntryHash(cUnreached.url)
	res[cUnreachedHash+"."+roots[0].domain] = []string{cUnreached.url}
	dummyPriv, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	dummyPub := b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&dummyPriv.PublicKey))
	linkIdx := 0
	for m := 0; m < 65; m++ {
		var leafHashes []string
		for l := 0; l < 17; l++ {
			linkIdx++
			if m == 0 && l == 0 {
				leafHashes = append(leafHashes, cKeepHash)
				continue
			}
			if m == 0 && l == 1 {
				leafHashes = append(leafHashes, cNewPartialHash)
				continue
			}
			if m == 64 && l == 16 {
				leafHashes = append(leafHashes, cUnreachedHash)
				continue
			}
			dURL := fmt.Sprintf("%s%s@dummy-%04d.trondisco.test", LinkPrefix, dummyPub, linkIdx)
			dh := EntryHash(dURL)
			res[dh+"."+roots[0].domain] = []string{dURL}
			leafHashes = append(leafHashes, dh)
		}
		midRec := BranchPrefix + strings.Join(leafHashes, ",")
		midHash := EntryHash(midRec)
		res[midHash+"."+roots[0].domain] = []string{midRec}
		midHashes = append(midHashes, midHash)
	}
	topLRec := BranchPrefix + strings.Join(midHashes, ",")
	topLHash := EntryHash(topLRec)
	res[topLHash+"."+roots[0].domain] = []string{topLRec}
	res[roots[0].domain] = []string{makeSignedRootRecord(t, roots[0].priv, roots[0].nodesHash, topLHash, 11)}

	// Rotate R1 and R2 to 62 fresh children on Gen 2 (total distinct children = 156 > 128).
	for r := 1; r <= 2; r++ {
		kids := make([]treeSpec, 31)
		for k := range kids {
			kids[k] = makeTree(fmt.Sprintf("trunclink-g2-r%d-c%02d.trondisco.test", r, k), fmt.Sprintf("198.51.%d.%d", 195+r, k+1), 50)
		}
		attachLinks(roots[r], kids, 11)
	}
	client.syncOnce()

	client.mu.Lock()
	r0Snap := client.treeState[roots[0].key]
	_, unreachedProtected := client.activeRootChildren[roots[0].key][cUnreached.key]
	_, newPartialProtected := client.activeRootChildren[roots[0].key][cNewPartial.key]
	wmUnreached, hasUnreachedWM := client.seqWatermarks[cUnreached.key]
	wmNewPartial, hasNewPartialWM := client.seqWatermarks[cNewPartial.key]
	client.mu.Unlock()
	if !r0Snap.incomplete {
		t.Fatal("expected R0 Gen-2 snapshot to be marked incomplete due to linksTruncated")
	}
	if !unreachedProtected {
		t.Fatal("linksTruncated dropped previously verified unreached child from activeRootChildren[R0]")
	}
	if !newPartialProtected {
		t.Fatal("linksTruncated did not retain newly discovered partialEdges child in activeRootChildren[R0]")
	}
	if !hasUnreachedWM || wmUnreached.seq != 50 {
		t.Fatalf("unreached child lost seq=50 watermark after linksTruncated: has=%v seq=%d", hasUnreachedWM, wmUnreached.seq)
	}
	if !hasNewPartialWM || wmNewPartial.seq != 50 {
		t.Fatalf("new partialEdges child lost seq=50 watermark after linksTruncated: has=%v seq=%d", hasNewPartialWM, wmNewPartial.seq)
	}

	res[cUnreached.domain] = []string{makeSignedRootRecord(t, cUnreached.priv, cUnreached.nodesHash, emptyHash, 49)}
	if _, err := client.SyncTree(context.Background(), cUnreached.url); err == nil {
		t.Fatal("expected unreached child after linksTruncated to reject rollback seq=49 < 50")
	}
	res[cNewPartial.domain] = []string{makeSignedRootRecord(t, cNewPartial.priv, cNewPartial.nodesHash, emptyHash, 49)}
	if _, err := client.SyncTree(context.Background(), cNewPartial.url); err == nil {
		t.Fatal("expected newly discovered partialEdges child to reject rollback seq=49 < 50")
	}
}

// NET-36 (Round-6 Finding #1c): When a fully resolved parent still links to a
// previously verified child that was skipped due to the 32-tree traversal budget
// (maxTreesPerSync), that child must keep its rollback protection until the
// parent authoritatively removes the link.
func TestDNSClientTraversalBudgetExhaustionPreservesPreviouslyVerifiedChild(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)
	res := make(mockTXTResolver)

	type treeSpec struct {
		priv      *ecdsa.PrivateKey
		domain    string
		url       string
		key       string
		nodesHash string
	}
	makeTree := func(domain, ip string, seq int32) treeSpec {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		nodesRec := makeNodesRecord(t, &corepb.Endpoint{Address: []byte(ip), Port: 18888, NodeId: make([]byte, 64)})
		nodesHash := EntryHash(nodesRec)
		res[nodesHash+"."+domain] = []string{nodesRec}
		res[emptyHash+"."+domain] = []string{emptyBranch}
		res[domain] = []string{makeSignedRootRecord(t, priv, nodesHash, emptyHash, seq)}
		return treeSpec{priv: priv, domain: domain, url: url, key: canonicalTreeKey(l), nodesHash: nodesHash}
	}
	attachLinks := func(parent treeSpec, children []treeSpec, seq int32) {
		if len(children) == 0 {
			res[parent.domain] = []string{makeSignedRootRecord(t, parent.priv, parent.nodesHash, emptyHash, seq)}
			return
		}
		var hashes []string
		for _, ch := range children {
			lh := EntryHash(ch.url)
			res[lh+"."+parent.domain] = []string{ch.url}
			hashes = append(hashes, lh)
		}
		lBranch := BranchPrefix + strings.Join(hashes, ",")
		lBranchHash := EntryHash(lBranch)
		res[lBranchHash+"."+parent.domain] = []string{lBranch}
		res[parent.domain] = []string{makeSignedRootRecord(t, parent.priv, parent.nodesHash, lBranchHash, seq)}
	}

	// Gen 1: R0 -> [P, tailChild] and tailChild -> grandTail (all seq=50).
	tailPool := []treeSpec{
		makeTree("budget-tail.trondisco.test", "198.51.200.1", 50),
		makeTree("budget-grandtail.trondisco.test", "198.51.200.2", 50),
	}
	sort.Slice(tailPool, func(i, j int) bool { return tailPool[i].key < tailPool[j].key })
	tailChild := tailPool[0]
	grandTail := tailPool[1]
	attachLinks(tailChild, []treeSpec{grandTail}, 50)
	parentP := makeTree("budget-p.trondisco.test", "198.51.200.3", 50)

	var roots [3]treeSpec
	var rootURLs []string
	for r := 0; r < 3; r++ {
		roots[r] = makeTree(fmt.Sprintf("budget-root-%d.trondisco.test", r), fmt.Sprintf("198.51.201.%d", r+1), 10)
		rootURLs = append(rootURLs, roots[r].url)
	}
	attachLinks(roots[0], []treeSpec{parentP, tailChild}, 10)
	for r := 1; r <= 2; r++ {
		kids := make([]treeSpec, 31)
		for k := range kids {
			kids[k] = makeTree(fmt.Sprintf("budget-g1-r%d-c%02d.trondisco.test", r, k), fmt.Sprintf("198.51.%d.%d", 202+r, k+1), 50)
		}
		attachLinks(roots[r], kids, 10)
	}

	var gen2Mu sync.Mutex
	gen2Queries := make(map[string]int)
	var deliveredMu sync.Mutex
	var lastDelivered []string
	client := NewClient(rootURLs, false, func(addrs []string) {
		deliveredMu.Lock()
		lastDelivered = append([]string(nil), addrs...)
		deliveredMu.Unlock()
	})
	client.resolver = res
	client.syncOnce()

	// Gen 2: P expands to 31 sub-children so DFS from R0 consumes all 32 tree
	// visits (R0 + P + 30 sub-children) BEFORE reaching tailChild, while R0 is
	// fully resolved and still links to tailChild; R1 & R2 rotate 62 fresh children.
	subKids := make([]treeSpec, 31)
	for k := range subKids {
		subKids[k] = makeTree(fmt.Sprintf("budget-sub-%02d.trondisco.test", k), fmt.Sprintf("198.51.205.%d", k+1), 50)
	}
	attachLinks(parentP, subKids, 51)
	for r := 1; r <= 2; r++ {
		kids := make([]treeSpec, 31)
		for k := range kids {
			kids[k] = makeTree(fmt.Sprintf("budget-g2-r%d-c%02d.trondisco.test", r, k), fmt.Sprintf("198.51.%d.%d", 206+r, k+1), 50)
		}
		attachLinks(roots[r], kids, 11)
	}
	client.resolver = &controlledOverlapResolver{
		records: res,
		onQuery: func(name string) {
			gen2Mu.Lock()
			gen2Queries[name]++
			gen2Mu.Unlock()
		},
	}
	deliveredMu.Lock()
	lastDelivered = nil
	deliveredMu.Unlock()
	client.syncOnce()
	client.resolver = res

	deliveredMu.Lock()
	gen2Addrs := make(map[string]struct{}, len(lastDelivered))
	for _, a := range lastDelivered {
		gen2Addrs[a] = struct{}{}
	}
	deliveredMu.Unlock()

	gen2Mu.Lock()
	for k := 0; k < 30; k++ {
		if gen2Queries[subKids[k].domain] == 0 {
			gen2Mu.Unlock()
			t.Fatalf("expected Gen 2 traversal to query subKids[%d] (%s)", k, subKids[k].domain)
		}
		wantAddr := fmt.Sprintf("198.51.205.%d:18888", k+1)
		if _, ok := gen2Addrs[wantAddr]; !ok {
			gen2Mu.Unlock()
			t.Fatalf("expected Gen 2 to collect subKids[%d] addr %s", k, wantAddr)
		}
	}
	if got := gen2Queries[subKids[30].domain]; got != 0 {
		gen2Mu.Unlock()
		t.Fatalf("expected subKids[30] to be skipped by 32-tree budget, got %d queries", got)
	}
	if got := gen2Queries[tailChild.domain]; got != 0 {
		gen2Mu.Unlock()
		t.Fatalf("expected tailChild to be skipped by 32-tree budget during Gen 2, got %d queries", got)
	}
	if got := gen2Queries[grandTail.domain]; got != 0 {
		gen2Mu.Unlock()
		t.Fatalf("expected grandTail to be skipped by 32-tree budget during Gen 2, got %d queries", got)
	}
	gen2Mu.Unlock()

	client.mu.Lock()
	_, tailProtected := client.activeRootChildren[roots[0].key][tailChild.key]
	_, grandProtected := client.activeRootChildren[roots[0].key][grandTail.key]
	tailWM, hasTailWM := client.seqWatermarks[tailChild.key]
	grandWM, hasGrandWM := client.seqWatermarks[grandTail.key]
	client.mu.Unlock()
	if !tailProtected || !grandProtected {
		t.Fatalf("traversal-budget skip dropped previously verified child protection: tail=%v grand=%v", tailProtected, grandProtected)
	}
	if !hasTailWM || tailWM.seq != 50 || !hasGrandWM || grandWM.seq != 50 {
		t.Fatalf("traversal-budget skipped children lost seq=50 watermarks: tail=(%v,%d) grand=(%v,%d)",
			hasTailWM, tailWM.seq, hasGrandWM, grandWM.seq)
	}

	res[tailChild.domain] = []string{makeSignedRootRecord(t, tailChild.priv, tailChild.nodesHash, emptyHash, 49)}
	if _, err := client.SyncTree(context.Background(), tailChild.url); err == nil {
		t.Fatal("expected traversal-budget-skipped tailChild to reject rollback seq=49 < 50")
	}

	// Gen 3: R0 authoritatively removes tailChild from its links -> both tailChild
	// and grandTail must be dropped from activeRootChildren[R0].
	attachLinks(roots[0], []treeSpec{parentP}, 11)
	client.syncOnce()
	client.mu.Lock()
	_, tailStill := client.activeRootChildren[roots[0].key][tailChild.key]
	_, grandStill := client.activeRootChildren[roots[0].key][grandTail.key]
	client.mu.Unlock()
	if tailStill || grandStill {
		t.Fatalf("authoritatively unlinked tailChild/grandTail still protected: tail=%v grand=%v", tailStill, grandStill)
	}
}

// NET-36 (Round-7 Finding #1): c.mu-protected deliveryCond coordinates syncOnce
// validation-through-onNodes delivery against BOTH cross-goroutine fresh
// publication AND cross-goroutine cache-hit returns, holds zero mutexes across
// onNodes and nested DNS I/O, supports reentrant SyncTree/syncOnce, and recovers
// cleanly on callback panic.
func TestDNSClientDeliveryMuCoordinatesPublicationAndReentrantCallback(t *testing.T) {
	emptyBranch := BranchPrefix
	emptyHash := EntryHash(emptyBranch)

	t.Run("syncTree_blocks_publication_until_onNodes_finishes", func(t *testing.T) {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := "delivery-order.trondisco.test"
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		rootKey := canonicalTreeKey(l)

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.210.49"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.210.50"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)
		root49 := makeSignedRootRecord(t, priv, nodes49Hash, emptyHash, 49)
		root50 := makeSignedRootRecord(t, priv, nodes50Hash, emptyHash, 50)

		synctest.Test(t, func(t *testing.T) {
			res := &controlledOverlapResolver{
				records: map[string][]string{
					domain:                     {root49},
					nodes49Hash + "." + domain: {nodes49},
					nodes50Hash + "." + domain: {nodes50},
					emptyHash + "." + domain:   {emptyBranch},
				},
			}

			inCallback := make(chan struct{})
			releaseCallback := make(chan struct{})
			sync50Waiting := make(chan struct{})
			var cbOnce, releaseOnce, waitOnce sync.Once
			unblockCallback := func() { releaseOnce.Do(func() { close(releaseCallback) }) }
			defer unblockCallback()

			var eventsMu sync.Mutex
			var events []string
			recordEvent := func(ev string) {
				eventsMu.Lock()
				events = append(events, ev)
				eventsMu.Unlock()
			}

			var client *Client
			client = NewClient([]string{url}, false, func(addrs []string) {
				recordEvent("onNodes:start:" + strings.Join(addrs, ","))
				client.mu.Lock()
				client.mu.Unlock()
				cbOnce.Do(func() {
					close(inCallback)
					<-releaseCallback
				})
				recordEvent("onNodes:end:" + strings.Join(addrs, ","))
			})
			client.resolver = res

			syncOnceDone := make(chan struct{})
			go func() {
				defer close(syncOnceDone)
				client.syncOnce()
			}()

			// 1. Hold onNodes(49) actively open with an explicit completion barrier.
			<-inCallback
			synctest.Wait()

			// 2. Advance root to seq=50, install onDeliveryWaitHook, and start concurrent SyncTree(50).
			res.mu.Lock()
			res.records[domain] = []string{root50}
			res.mu.Unlock()
			client.mu.Lock()
			client.onDeliveryWaitHook = func() {
				waitOnce.Do(func() { close(sync50Waiting) })
			}
			client.mu.Unlock()

			sync50Done := make(chan error, 1)
			go func() {
				nodes, err := client.SyncTree(context.Background(), url)
				if err == nil && (len(nodes) != 1 || nodes[0].Addr(false) != "198.51.210.50:18888") {
					err = fmt.Errorf("unexpected SyncTree(50) nodes: %+v", nodes)
				}
				recordEvent("sync50Done")
				sync50Done <- err
			}()

			// 3. Prove SyncTree(50) observed deliveryActive==true, captured deliveryDone,
			// AND is durably parked inside select { case <-done: case <-ctx.Done(): }.
			<-sync50Waiting
			synctest.Wait()

			select {
			case err := <-sync50Done:
				t.Fatalf("SyncTree(50) returned while onNodes(49) was still open (err=%v)", err)
			default:
			}
			client.mu.Lock()
			seqWhileHeld := client.rootSeq[rootKey]
			client.mu.Unlock()
			if seqWhileHeld != 49 {
				t.Fatalf("SyncTree(50) published seq=%d while onNodes(49) was still open", seqWhileHeld)
			}

			// 4. Release onNodes(49): callback MUST finish strictly BEFORE SyncTree(50) publishes & returns.
			unblockCallback()
			<-syncOnceDone
			if err := <-sync50Done; err != nil {
				t.Fatalf("SyncTree(50) failed: %v", err)
			}

			eventsMu.Lock()
			gotEvents := append([]string(nil), events...)
			eventsMu.Unlock()
			wantEvents := []string{
				"onNodes:start:198.51.210.49:18888",
				"onNodes:end:198.51.210.49:18888",
				"sync50Done",
			}
			if strings.Join(gotEvents, "|") != strings.Join(wantEvents, "|") {
				t.Fatalf("unexpected delivery/publish ordering: got %v, want %v", gotEvents, wantEvents)
			}
			client.mu.Lock()
			finalSeq := client.rootSeq[rootKey]
			active, depth, owner, doneCh := client.deliveryActive, client.deliveryDepth, client.deliveryOwnerGID, client.deliveryDone
			client.mu.Unlock()
			if finalSeq != 50 {
				t.Fatalf("final rootSeq = %d, want 50", finalSeq)
			}
			if active || depth != 0 || owner != 0 || doneCh != nil {
				t.Fatalf("delivery state not clean after completion: active=%v depth=%d owner=%d done=%v", active, depth, owner, doneCh)
			}
		})
	})

	t.Run("reentrant_SyncTree50_plus_concurrent_cache_hit_SyncTree50", func(t *testing.T) {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := "delivery-reentrant-cachehit.trondisco.test"
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.211.49"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.211.50"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)
		root49 := makeSignedRootRecord(t, priv, nodes49Hash, emptyHash, 49)
		root50 := makeSignedRootRecord(t, priv, nodes50Hash, emptyHash, 50)

		synctest.Test(t, func(t *testing.T) {
			var client *Client
			var nestedNodes []DNSNode
			var nestedErr error
			var nested50Lookups, goroutineB50Lookups atomic.Int32
			var afterNested atomic.Bool

			res := &controlledOverlapResolver{
				records: map[string][]string{
					domain:                     {root49},
					nodes49Hash + "." + domain: {nodes49},
					nodes50Hash + "." + domain: {nodes50},
					emptyHash + "." + domain:   {emptyBranch},
				},
				onQuery: func(name string) {
					if name == nodes50Hash+"."+domain {
						if !afterNested.Load() {
							nested50Lookups.Add(1)
							// Prove c.mu is NOT held during nested reentrant DNS I/O!
							client.mu.Lock()
							client.mu.Unlock()
						} else {
							goroutineB50Lookups.Add(1)
						}
					}
				},
			}

			pausedAfterNested := make(chan struct{})
			releaseCallback := make(chan struct{})
			goroutineBWaiting := make(chan struct{})
			var releaseOnce, waitOnce sync.Once
			unblockCallback := func() { releaseOnce.Do(func() { close(releaseCallback) }) }
			defer unblockCallback()

			var eventsMu sync.Mutex
			var events []string
			recordEvent := func(ev string) {
				eventsMu.Lock()
				events = append(events, ev)
				eventsMu.Unlock()
			}

			client = NewClient([]string{url}, false, func(addrs []string) {
				res.mu.Lock()
				res.records[domain] = []string{root50}
				res.mu.Unlock()
				nestedNodes, nestedErr = client.SyncTree(context.Background(), url)
				afterNested.Store(true)
				recordEvent("onNodes:nested50Done")
				close(pausedAfterNested)
				<-releaseCallback
				recordEvent("onNodes:end")
			})
			client.resolver = res

			syncOnceDone := make(chan struct{})
			go func() {
				defer close(syncOnceDone)
				client.syncOnce()
			}()

			<-pausedAfterNested
			synctest.Wait()
			if nestedErr != nil {
				t.Fatalf("reentrant SyncTree(50) failed: %v", nestedErr)
			}
			if len(nestedNodes) != 1 || nestedNodes[0].Addr(false) != "198.51.211.50:18888" {
				t.Fatalf("reentrant SyncTree(50) nodes = %+v, want 198.51.211.50:18888", nestedNodes)
			}
			if nested50Lookups.Load() == 0 {
				t.Fatal("expected nested SyncTree(50) to perform DNS lookup")
			}

			// Clear low-level entry cache so Goroutine B taking zero nodes50Hash lookups
			// proves it took the treeState cache-hit path.
			client.mu.Lock()
			client.cache = make(map[string]Entry)
			client.onDeliveryWaitHook = func() {
				waitOnce.Do(func() { close(goroutineBWaiting) })
			}
			client.mu.Unlock()

			syncBDone := make(chan error, 1)
			go func() {
				nodes, err := client.SyncTree(context.Background(), url)
				if err == nil && (len(nodes) != 1 || nodes[0].Addr(false) != "198.51.211.50:18888") {
					err = fmt.Errorf("unexpected Goroutine B nodes: %+v", nodes)
				}
				recordEvent("syncBReturned")
				syncBDone <- err
			}()

			// Deterministically prove Goroutine B captured deliveryDone and is durably parked.
			<-goroutineBWaiting
			synctest.Wait()
			if goroutineB50Lookups.Load() != 0 {
				t.Fatalf("expected Goroutine B to take cache-hit path (0 nodes50Hash lookups), got %d", goroutineB50Lookups.Load())
			}
			select {
			case err := <-syncBDone:
				t.Fatalf("Goroutine B cache-hit SyncTree(50) returned before onNodes(49) finished (err=%v)", err)
			default:
			}

			unblockCallback()
			<-syncOnceDone
			if err := <-syncBDone; err != nil {
				t.Fatalf("Goroutine B failed: %v", err)
			}

			eventsMu.Lock()
			gotEvents := append([]string(nil), events...)
			eventsMu.Unlock()
			wantEvents := []string{"onNodes:nested50Done", "onNodes:end", "syncBReturned"}
			if strings.Join(gotEvents, "|") != strings.Join(wantEvents, "|") {
				t.Fatalf("unexpected reentrant/cache-hit order: got %v, want %v", gotEvents, wantEvents)
			}
			client.mu.Lock()
			active, depth, owner, doneCh := client.deliveryActive, client.deliveryDepth, client.deliveryOwnerGID, client.deliveryDone
			client.mu.Unlock()
			if active || depth != 0 || owner != 0 || doneCh != nil {
				t.Fatalf("delivery state leaked: active=%v depth=%d owner=%d done=%v", active, depth, owner, doneCh)
			}
		})
	})

	t.Run("reentrant_syncOnce_and_panic_recovery_wakes_waiter", func(t *testing.T) {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := "delivery-reentrant-synconce.trondisco.test"
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.212.49"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.212.50"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)
		nodes51 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.212.51"), Port: 18888, NodeId: make([]byte, 64)})
		nodes51Hash := EntryHash(nodes51)
		root49 := makeSignedRootRecord(t, priv, nodes49Hash, emptyHash, 49)
		root50 := makeSignedRootRecord(t, priv, nodes50Hash, emptyHash, 50)
		root51 := makeSignedRootRecord(t, priv, nodes51Hash, emptyHash, 51)

		synctest.Test(t, func(t *testing.T) {
			res := &controlledOverlapResolver{
				records: map[string][]string{
					domain:                     {root49},
					nodes49Hash + "." + domain: {nodes49},
					nodes50Hash + "." + domain: {nodes50},
					nodes51Hash + "." + domain: {nodes51},
					emptyHash + "." + domain:   {emptyBranch},
				},
			}

			// Part A: Guarded 1-level reentrant syncOnce inside onNodes.
			var client *Client
			var delivered [][]string
			var depthCount atomic.Int32
			client = NewClient([]string{url}, false, func(addrs []string) {
				delivered = append(delivered, append([]string(nil), addrs...))
				if depthCount.Add(1) == 1 {
					res.mu.Lock()
					res.records[domain] = []string{root50}
					res.mu.Unlock()
					client.syncOnce()
				}
			})
			client.resolver = res
			client.syncOnce()

			if len(delivered) != 2 || delivered[0][0] != "198.51.212.49:18888" || delivered[1][0] != "198.51.212.50:18888" {
				t.Fatalf("unexpected reentrant syncOnce deliveries: %+v", delivered)
			}
			client.mu.Lock()
			active, depth, owner, doneCh := client.deliveryActive, client.deliveryDepth, client.deliveryOwnerGID, client.deliveryDone
			client.mu.Unlock()
			if active || depth != 0 || owner != 0 || doneCh != nil {
				t.Fatalf("delivery state leaked after reentrant syncOnce: active=%v depth=%d owner=%d done=%v", active, depth, owner, doneCh)
			}

			// Part B: Panic inside onNodes closes deliveryDone and wakes a durably parked SyncTree(51).
			inPanicCB := make(chan struct{})
			triggerPanic := make(chan struct{})
			sync51Waiting := make(chan struct{})
			var triggerOnce, waitOnce sync.Once
			releasePanic := func() { triggerOnce.Do(func() { close(triggerPanic) }) }
			defer releasePanic()

			clientPanic := NewClient([]string{url}, false, func(addrs []string) {
				close(inPanicCB)
				<-triggerPanic
				panic("simulated onNodes panic")
			})
			clientPanic.resolver = res

			panicCaught := make(chan any, 1)
			go func() {
				defer func() { panicCaught <- recover() }()
				clientPanic.syncOnce()
			}()
			<-inPanicCB
			synctest.Wait()

			res.mu.Lock()
			res.records[domain] = []string{root51}
			res.mu.Unlock()
			clientPanic.mu.Lock()
			clientPanic.onDeliveryWaitHook = func() {
				waitOnce.Do(func() { close(sync51Waiting) })
			}
			clientPanic.mu.Unlock()

			sync51Nodes := make(chan []DNSNode, 1)
			sync51Err := make(chan error, 1)
			go func() {
				nodes, err := clientPanic.SyncTree(context.Background(), url)
				sync51Nodes <- nodes
				sync51Err <- err
			}()

			// Prove SyncTree(51) captured deliveryDone AND is durably parked before panicking onNodes.
			<-sync51Waiting
			synctest.Wait()
			select {
			case err := <-sync51Err:
				t.Fatalf("SyncTree(51) returned before onNodes panic unwound (err=%v)", err)
			default:
			}

			releasePanic()
			if r := <-panicCaught; r == nil {
				t.Fatal("expected simulated panic from onNodes")
			}
			if err := <-sync51Err; err != nil {
				t.Fatalf("SyncTree(51) failed after panic recovery: %v", err)
			}
			got51 := <-sync51Nodes
			if len(got51) != 1 || got51[0].Addr(false) != "198.51.212.51:18888" {
				t.Fatalf("SyncTree(51) nodes = %+v, want 198.51.212.51:18888", got51)
			}
			clientPanic.mu.Lock()
			active, depth, owner, doneCh = clientPanic.deliveryActive, clientPanic.deliveryDepth, clientPanic.deliveryOwnerGID, clientPanic.deliveryDone
			clientPanic.mu.Unlock()
			if active || depth != 0 || owner != 0 || doneCh != nil {
				t.Fatalf("delivery state leaked after panic recovery: active=%v depth=%d owner=%d done=%v", active, depth, owner, doneCh)
			}
		})
	})

	t.Run("cache_hit_SyncTree_cancelled_while_waiting_behind_onNodes", func(t *testing.T) {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := "delivery-cancel-cachehit.trondisco.test"
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		rootKey := canonicalTreeKey(l)

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.213.49"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes50 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.213.50"), Port: 18888, NodeId: make([]byte, 64)})
		nodes50Hash := EntryHash(nodes50)
		root49 := makeSignedRootRecord(t, priv, nodes49Hash, emptyHash, 49)
		root50 := makeSignedRootRecord(t, priv, nodes50Hash, emptyHash, 50)

		synctest.Test(t, func(t *testing.T) {
			var goroutineB50Lookups atomic.Int32
			var afterNested atomic.Bool
			res := &controlledOverlapResolver{
				records: map[string][]string{
					domain:                     {root49},
					nodes49Hash + "." + domain: {nodes49},
					nodes50Hash + "." + domain: {nodes50},
					emptyHash + "." + domain:   {emptyBranch},
				},
				onQuery: func(name string) {
					if name == nodes50Hash+"."+domain && afterNested.Load() {
						goroutineB50Lookups.Add(1)
					}
				},
			}

			pausedAfterNested := make(chan struct{})
			releaseCallback := make(chan struct{})
			bWaiting := make(chan struct{})
			var releaseOnce, waitOnce sync.Once
			unblockCallback := func() { releaseOnce.Do(func() { close(releaseCallback) }) }
			defer unblockCallback()

			var client *Client
			var nestedErr error
			client = NewClient([]string{url}, false, func(addrs []string) {
				res.mu.Lock()
				res.records[domain] = []string{root50}
				res.mu.Unlock()
				_, nestedErr = client.SyncTree(context.Background(), url)
				afterNested.Store(true)
				close(pausedAfterNested)
				<-releaseCallback
			})
			client.resolver = res

			syncOnceDone := make(chan struct{})
			go func() {
				defer close(syncOnceDone)
				client.syncOnce()
			}()
			<-pausedAfterNested
			synctest.Wait()
			if nestedErr != nil {
				t.Fatalf("nested SyncTree(50) failed: %v", nestedErr)
			}

			// Clear low-level entry cache so Goroutine B uses the treeState cache-hit path.
			client.mu.Lock()
			client.cache = make(map[string]Entry)
			client.onDeliveryWaitHook = func() {
				waitOnce.Do(func() { close(bWaiting) })
			}
			client.mu.Unlock()

			cancelCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type syncRes struct {
				nodes []DNSNode
				err   error
			}
			bResCh := make(chan syncRes, 1)
			go func() {
				nodes, err := client.SyncTree(cancelCtx, url)
				bResCh <- syncRes{nodes: nodes, err: err}
			}()

			// Prove Goroutine B is durably parked inside select waiting on deliveryDone.
			<-bWaiting
			synctest.Wait()
			if goroutineB50Lookups.Load() != 0 {
				t.Fatalf("expected cache-hit path (0 nodes50Hash lookups), got %d", goroutineB50Lookups.Load())
			}
			select {
			case res := <-bResCh:
				t.Fatalf("cache-hit SyncTree returned before cancel (nodes=%d err=%v)", len(res.nodes), res.err)
			default:
			}
			client.mu.Lock()
			pinRefsBeforeCancel := 0
			if pe := client.pinnedSeq[rootKey]; pe != nil {
				pinRefsBeforeCancel = pe.refs
			}
			client.mu.Unlock()
			if pinRefsBeforeCancel != 2 {
				t.Fatalf("expected 2 pinnedSeq refs while Goroutine B is parked, got %d", pinRefsBeforeCancel)
			}

			// Cancel Goroutine B while onNodes(49) is STILL paused: B must return
			// context.Canceled with 0 nodes immediately and release its sequence pin.
			cancel()
			bRes := <-bResCh
			if !errors.Is(bRes.err, context.Canceled) {
				t.Fatalf("cancelled cache-hit SyncTree err = %v, want context.Canceled", bRes.err)
			}
			if len(bRes.nodes) != 0 {
				t.Fatalf("cancelled cache-hit SyncTree returned %d nodes, want 0", len(bRes.nodes))
			}
			client.mu.Lock()
			pinRefsWhileCBOpen := 0
			if pe := client.pinnedSeq[rootKey]; pe != nil {
				pinRefsWhileCBOpen = pe.refs
			}
			client.mu.Unlock()
			if pinRefsWhileCBOpen != 1 {
				t.Fatalf("cancelled cache-hit waiter retained pin: pinnedSeq refs = %d, want 1 (only syncOnce)", pinRefsWhileCBOpen)
			}

			unblockCallback()
			<-syncOnceDone
			client.mu.Lock()
			pinsAfter := len(client.pinnedSeq)
			client.mu.Unlock()
			if pinsAfter != 0 {
				t.Fatalf("pinnedSeq leaked %d entries", pinsAfter)
			}
		})
	})

	t.Run("fresh_publish_SyncTree_cancelled_while_waiting_behind_onNodes", func(t *testing.T) {
		priv, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		domain := "delivery-cancel-fresh.trondisco.test"
		url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
		l, _ := ParseLinkEntry(url)
		rootKey := canonicalTreeKey(l)

		nodes49 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.214.49"), Port: 18888, NodeId: make([]byte, 64)})
		nodes49Hash := EntryHash(nodes49)
		nodes51 := makeNodesRecord(t, &corepb.Endpoint{Address: []byte("198.51.214.51"), Port: 18888, NodeId: make([]byte, 64)})
		nodes51Hash := EntryHash(nodes51)
		root49 := makeSignedRootRecord(t, priv, nodes49Hash, emptyHash, 49)
		root51 := makeSignedRootRecord(t, priv, nodes51Hash, emptyHash, 51)

		synctest.Test(t, func(t *testing.T) {
			res := &controlledOverlapResolver{
				records: map[string][]string{
					domain:                     {root49},
					nodes49Hash + "." + domain: {nodes49},
					nodes51Hash + "." + domain: {nodes51},
					emptyHash + "." + domain:   {emptyBranch},
				},
			}

			inCallback := make(chan struct{})
			releaseCallback := make(chan struct{})
			bWaiting := make(chan struct{})
			var releaseOnce, waitOnce sync.Once
			unblockCallback := func() { releaseOnce.Do(func() { close(releaseCallback) }) }
			defer unblockCallback()

			client := NewClient([]string{url}, false, func(addrs []string) {
				close(inCallback)
				<-releaseCallback
			})
			client.resolver = res

			syncOnceDone := make(chan struct{})
			go func() {
				defer close(syncOnceDone)
				client.syncOnce()
			}()
			<-inCallback
			synctest.Wait()

			res.mu.Lock()
			res.records[domain] = []string{root51}
			res.mu.Unlock()
			client.mu.Lock()
			client.onDeliveryWaitHook = func() {
				waitOnce.Do(func() { close(bWaiting) })
			}
			client.mu.Unlock()

			cancelCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type syncRes struct {
				nodes []DNSNode
				err   error
			}
			bResCh := make(chan syncRes, 1)
			go func() {
				nodes, err := client.SyncTree(cancelCtx, url)
				bResCh <- syncRes{nodes: nodes, err: err}
			}()

			<-bWaiting
			synctest.Wait()
			select {
			case res := <-bResCh:
				t.Fatalf("fresh SyncTree returned before cancel (nodes=%d err=%v)", len(res.nodes), res.err)
			default:
			}
			client.mu.Lock()
			pinRefsBeforeCancel := 0
			if pe := client.pinnedSeq[rootKey]; pe != nil {
				pinRefsBeforeCancel = pe.refs
			}
			client.mu.Unlock()
			if pinRefsBeforeCancel != 2 {
				t.Fatalf("expected 2 pinnedSeq refs while fresh waiter is parked, got %d", pinRefsBeforeCancel)
			}

			cancel()
			bRes := <-bResCh
			if !errors.Is(bRes.err, context.Canceled) {
				t.Fatalf("cancelled fresh SyncTree err = %v, want context.Canceled", bRes.err)
			}
			if len(bRes.nodes) != 0 {
				t.Fatalf("cancelled fresh SyncTree returned %d nodes, want 0", len(bRes.nodes))
			}
			client.mu.Lock()
			pinRefsWhileCBOpen := 0
			if pe := client.pinnedSeq[rootKey]; pe != nil {
				pinRefsWhileCBOpen = pe.refs
			}
			client.mu.Unlock()
			if pinRefsWhileCBOpen != 1 {
				t.Fatalf("cancelled fresh waiter retained pin: pinnedSeq refs = %d, want 1 (only syncOnce)", pinRefsWhileCBOpen)
			}

			unblockCallback()
			<-syncOnceDone

			client.mu.Lock()
			gotSeq := client.rootSeq[rootKey]
			pinsAfter := len(client.pinnedSeq)
			client.mu.Unlock()
			if gotSeq != 49 {
				t.Fatalf("cancelled fresh SyncTree still published seq=%d, want 49", gotSeq)
			}
			if pinsAfter != 0 {
				t.Fatalf("pinnedSeq leaked %d entries after fresh cancel", pinsAfter)
			}
		})
	})
}

// NET-36 (Round-7/8 Finding #2 & #3): Verify absolute in-lock seqWatermarks cap
// at EVERY mutation boundary (both insert and contraction) via onWatermarkMutationLocked,
// plus exact final map length (128) and persisted value of brand-new-at-cap.
func TestDNSClientWatermarkStrictInLockBoundOnInsertAndContraction(t *testing.T) {
	c := NewClient(nil, false, nil)
	c.configuredRoots = map[string]struct{}{
		"r0": {},
		"r1": {},
		"r2": {},
	}
	c.syncGen = 5

	var insertEvents, contractionEvents int
	var violations []string
	c.onWatermarkMutationLocked = func(phase string, length, limit int) {
		switch phase {
		case "insert":
			insertEvents++
		case "contraction":
			contractionEvents++
		}
		if length > limit {
			violations = append(violations, fmt.Sprintf("%s: len=%d > limit=%d", phase, length, limit))
		}
	}

	// Seed 124 active children (62 on r0, 31 on r1, 31 on r2) -> limit = 124 + 32 = 156.
	c.activeRootChildren = map[string]map[string]struct{}{
		"r0": make(map[string]struct{}, 62),
		"r1": make(map[string]struct{}, 31),
		"r2": make(map[string]struct{}, 31),
	}
	c.mu.Lock()
	for i := 0; i < 62; i++ {
		k := fmt.Sprintf("r0-c%02d", i)
		c.activeRootChildren["r0"][k] = struct{}{}
		c.seqWatermarks[k] = treeSeqWatermark{seq: 50, lastSeen: 3}
	}
	for i := 0; i < 31; i++ {
		k1 := fmt.Sprintf("r1-c%02d", i)
		k2 := fmt.Sprintf("r2-c%02d", i)
		c.activeRootChildren["r1"][k1] = struct{}{}
		c.activeRootChildren["r2"][k2] = struct{}{}
		c.seqWatermarks[k1] = treeSeqWatermark{seq: 50, lastSeen: 4}
		c.seqWatermarks[k2] = treeSeqWatermark{seq: 50, lastSeen: 4}
	}
	// Add 31 inactive historical entries -> total 155 <= 156.
	for i := 0; i < 31; i++ {
		c.recordWatermarkLocked(fmt.Sprintf("old-%02d", i), 50, 2)
	}
	if len(c.seqWatermarks) != 155 || c.seqWatermarkLimitLocked() != 156 {
		c.mu.Unlock()
		t.Fatalf("pre-contraction state: len=%d limit=%d, want 155 and 156", len(c.seqWatermarks), c.seqWatermarkLimitLocked())
	}

	// Contract r0 to 0 children: prospective limit drops 156 -> 128; commitRootEdgesLocked
	// must evict down to 128 BEFORE committing activeRootChildren["r0"] = {}.
	emptyTracker := &rootEdgeTracker{
		resolvedEdges: map[string][]string{"r0": nil},
		partialEdges:  map[string][]string{},
		reached:       map[string]struct{}{"r0": {}},
	}
	c.commitRootEdgesLocked("r0", emptyTracker)
	afterContractLen := len(c.seqWatermarks)
	afterContractLimit := c.seqWatermarkLimitLocked()
	if afterContractLimit != maxSeqWatermarkEntries || afterContractLen != maxSeqWatermarkEntries {
		c.mu.Unlock()
		t.Fatalf("post-contraction state: len=%d limit=%d, want exact %d", afterContractLen, afterContractLimit, maxSeqWatermarkEntries)
	}
	// All 62 active children of r1 and r2 must remain intact.
	for i := 0; i < 31; i++ {
		if _, ok := c.seqWatermarks[fmt.Sprintf("r1-c%02d", i)]; !ok {
			c.mu.Unlock()
			t.Fatalf("contraction evicted active r1-c%02d", i)
		}
		if _, ok := c.seqWatermarks[fmt.Sprintf("r2-c%02d", i)]; !ok {
			c.mu.Unlock()
			t.Fatalf("contraction evicted active r2-c%02d", i)
		}
	}

	// Ordinary missing-key insert at full 128 capacity must never momentarily reach 129,
	// must keep exact length 128, and must persist brand-new-at-cap with seq=50.
	c.recordWatermarkLocked("brand-new-at-cap", 50, 5)
	finalLen := len(c.seqWatermarks)
	newWM, hasNew := c.seqWatermarks["brand-new-at-cap"]
	c.mu.Unlock()

	if len(violations) > 0 {
		t.Fatalf("mutation-boundary in-lock bound violated: %v", violations)
	}
	if insertEvents != 32 || contractionEvents != 1 {
		t.Fatalf("unexpected mutation hook counts: insert=%d contraction=%d, want (32, 1)", insertEvents, contractionEvents)
	}
	if finalLen != maxSeqWatermarkEntries {
		t.Fatalf("final len(seqWatermarks) = %d, want exact %d", finalLen, maxSeqWatermarkEntries)
	}
	if !hasNew || newWM.seq != 50 {
		t.Fatalf("brand-new-at-cap missing or wrong seq: has=%v seq=%d, want (true, 50)", hasNew, newWM.seq)
	}
}

func TestDNSNodeAddrDualStackPrefersIPv4(t *testing.T) {
	dual := DNSNode{IPv4: "198.51.100.1", IPv6: "2001:db8::1", Port: 18888}
	if got := dual.Addr(false); got != "198.51.100.1:18888" {
		t.Fatalf("dual.Addr(false) = %q, want 198.51.100.1:18888", got)
	}
	if got := dual.Addr(true); got != "198.51.100.1:18888" {
		t.Fatalf("dual.Addr(true) = %q, want 198.51.100.1:18888 (IPv4 preferred)", got)
	}

	v6Only := DNSNode{IPv6: "2001:db8::2", Port: 18888}
	if got := v6Only.Addr(false); got != "" {
		t.Fatalf("v6Only.Addr(false) = %q, want empty", got)
	}
	if got := v6Only.Addr(true); got != "[2001:db8::2]:18888" {
		t.Fatalf("v6Only.Addr(true) = %q, want [2001:db8::2]:18888", got)
	}

	v4Only := DNSNode{IPv4: "198.51.100.3", Port: 18888}
	if got := v4Only.Addr(true); got != "198.51.100.3:18888" {
		t.Fatalf("v4Only.Addr(true) = %q, want 198.51.100.3:18888", got)
	}
	if got := (DNSNode{IPv4: "198.51.100.3", Port: 0}).Addr(true); got != "" {
		t.Fatalf("zero-port Addr(true) = %q, want empty", got)
	}

	// IPv6-only local host (enableIPv4=false, enableIPv6=true) selects IPv6 on
	// dual-stack peers and drops IPv4-only peers matching Node.java & DnsManager.java.
	if got := dual.AddrForFamilies(false, true); got != "[2001:db8::1]:18888" {
		t.Fatalf("dual.AddrForFamilies(false, true) = %q, want [2001:db8::1]:18888", got)
	}
	if got := v4Only.AddrForFamilies(false, true); got != "" {
		t.Fatalf("v4Only.AddrForFamilies(false, true) = %q, want empty", got)
	}
	if got := v6Only.AddrForFamilies(false, true); got != "[2001:db8::2]:18888" {
		t.Fatalf("v6Only.AddrForFamilies(false, true) = %q, want [2001:db8::2]:18888", got)
	}

	// Verify Client.SetEnableIPv4(false) routes syncOnce and SyncTree through IPv6-only selection.
	priv, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	domain := "v6only.trondisco.test"
	url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&priv.PublicKey)) + "@" + domain
	nodesRec := makeNodesRecord(t,
		&corepb.Endpoint{Address: []byte("198.51.100.1"), Port: 18888, NodeId: make([]byte, 64)},
		&corepb.Endpoint{Address: []byte("198.51.100.2"), AddressIpv6: []byte("2001:db8::2"), Port: 18889, NodeId: make([]byte, 64)},
		&corepb.Endpoint{AddressIpv6: []byte("2001:db8::3"), Port: 18890, NodeId: make([]byte, 64)},
	)
	nodesHash := EntryHash(nodesRec)
	emptyHash := EntryHash(BranchPrefix)
	res := mockTXTResolver{
		domain:                   {makeSignedRootRecord(t, priv, nodesHash, emptyHash, 1)},
		nodesHash + "." + domain: {nodesRec},
		emptyHash + "." + domain: {BranchPrefix},
	}
	var delivered []string
	c := NewClient([]string{url}, true, func(addrs []string) {
		delivered = append([]string(nil), addrs...)
	})
	c.SetEnableIPv4(false)
	c.resolver = res
	c.syncOnce()
	if len(delivered) != 2 || delivered[0] != "[2001:db8::2]:18889" || delivered[1] != "[2001:db8::3]:18890" {
		t.Fatalf("IPv6-only Client syncOnce delivered = %v, want [[2001:db8::2]:18889 [2001:db8::3]:18890]", delivered)
	}
	synced, err := c.SyncTree(context.Background(), url)
	if err != nil || len(synced) != 2 {
		t.Fatalf("IPv6-only Client SyncTree = (%v, %v), want 2 nodes", synced, err)
	}
}

func TestParseNodesEntryResourceLimits(t *testing.T) {
	if _, err := ParseNodesEntry(NodesPrefix + strings.Repeat("\"", maxNodesEntryBytes)); err == nil {
		t.Fatal("oversize TXT accepted before quote removal")
	}
	eps := make([]*corepb.Endpoint, maxNodesPerEntry)
	for i := range eps {
		eps[i] = &corepb.Endpoint{Address: []byte("198.51.100.1"), Port: 18888}
	}
	if e, err := ParseNodesEntry(makeNodesRecord(t, eps...)); err != nil || len(e.Nodes) != maxNodesPerEntry {
		t.Fatalf("at cap: %v %v", e, err)
	}
	if _, err := ParseNodesEntry(makeNodesRecord(t, append(eps, &corepb.Endpoint{})...)); err == nil {
		t.Fatal("filtered endpoint bypassed wire count")
	}
	// Assemble individually valid cached leaves larger than the tree budget.
	c := NewClient(nil, false, nil)
	var hashes []string
	for i := 0; i <= maxTreeNodes/maxNodesPerEntry; i++ {
		hash := EntryHash(fmt.Sprint(i))
		hashes = append(hashes, hash)
		c.cache["test:"+hash] = &NodesEntry{Nodes: make([]DNSNode, maxNodesPerEntry)}
	}
	top := EntryHash("top")
	c.cache["test:"+top] = &BranchEntry{Children: hashes}
	if _, _, _, err := c.walkSubtree(context.Background(), "test", top, false); err == nil {
		t.Fatal("tree node budget exceeded")
	}
}

func TestParseRootSequenceAndSplitTreeRoot(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	e, l := EntryHash("e"), EntryHash("l")
	if _, err := ParseRootEntry(makeSignedRootRecord(t, key, e, l, -1), &key.PublicKey); err == nil {
		t.Fatal("accepted negative first sequence")
	}
	for _, seq := range []int32{0, 7} {
		txt := makeSignedRootRecord(t, key, e, l, seq)
		wire, err := decodeBase64URL(strings.TrimPrefix(txt, RootPrefix))
		if err != nil {
			t.Fatal(err)
		}
		_, _, tag := protowire.ConsumeTag(wire)
		root, n := protowire.ConsumeBytes(wire[tag:])
		sig := wire[tag+n:]
		_, _, field := protowire.ConsumeField(root)
		var split []byte
		for _, chunk := range [][]byte{root[:field], root[field:]} {
			split = protowire.AppendBytes(protowire.AppendTag(split, 1, protowire.BytesType), chunk)
		}
		got, err := ParseRootEntry(RootPrefix+base64.RawURLEncoding.EncodeToString(append(split, sig...)), &key.PublicKey)
		if err != nil || got.ERoot != e || got.LRoot != l || got.Seq != seq {
			t.Fatalf("split root = %v err=%v", got, err)
		}
	}
}

func TestDNSRefreshFailureRecoveryAndEmptySet(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	prefix := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&key.PublicKey)) + "@"
	empty := EntryHash(BranchPrefix)
	records := mockTXTResolver{}
	set := func(domain, ip string, seq int32) {
		leaf := BranchPrefix
		if ip != "" {
			leaf = makeNodesRecord(t, &corepb.Endpoint{Address: []byte(ip), Port: 18888})
		}
		records[domain] = []string{makeSignedRootRecord(t, key, EntryHash(leaf), empty, seq)}
		records[EntryHash(leaf)+"."+domain] = []string{leaf}
		records[empty+"."+domain] = []string{BranchPrefix}
	}
	var calls [][]string
	c := NewClient([]string{prefix + "a.test", prefix + "b.test"}, false, func(addresses []string) { sort.Strings(addresses); calls = append(calls, addresses) })
	c.SetConfiguredOnly(true)
	c.resolver = records
	set("a.test", "192.0.2.1", 1)
	set("b.test", "192.0.2.2", 1)
	if !c.syncOnce() || len(calls) != 1 || len(calls[0]) != 2 {
		t.Fatalf("initial sync: %v", calls)
	}
	delete(records, "a.test")
	set("b.test", "192.0.2.3", 2)
	if c.syncOnce() || len(calls) != 2 || strings.Join(calls[1], ",") != "192.0.2.1:18888,192.0.2.3:18888" {
		t.Fatalf("partial sync: %v", calls)
	}
	delete(records, "b.test")
	if c.syncOnce() || len(calls) != 2 {
		t.Fatalf("failed refresh published: %v", calls)
	}
	set("a.test", "", 2)
	set("b.test", "", 3)
	if !c.syncOnce() || len(calls) != 3 || len(calls[2]) != 0 {
		t.Fatalf("empty set not published: %v", calls)
	}
}

type recoveringTXTResolver struct {
	mockTXTResolver
	recovery time.Time
}

func (r recoveringTXTResolver) LookupTXT(ctx context.Context, name string) ([]string, error) {
	if name != "cold.test" && time.Now().Before(r.recovery) {
		return nil, errors.New("temporary lookup failure")
	}
	return r.mockTXTResolver.LookupTXT(ctx, name)
}

func TestDNSColdStartRetry(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	url := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&key.PublicKey)) + "@cold.test"
	hash := EntryHash(BranchPrefix)
	root := makeSignedRootRecord(t, key, hash, hash, 1)
	synctest.Test(t, func(t *testing.T) {
		records := mockTXTResolver{"cold.test": {root}, hash + ".cold.test": {BranchPrefix}}
		var delivered atomic.Int32
		c := NewClient([]string{url}, false, func([]string) { delivered.Add(1) })
		c.resolver = recoveringTXTResolver{records, time.Now().Add(defaultSyncDelay + time.Second)}
		c.Start()
		defer c.Stop()
		time.Sleep(defaultSyncDelay + time.Second)
		synctest.Wait()
		if delivered.Load() != 0 {
			t.Fatal("missing subtree published")
		}

		time.Sleep(initialRetryDelay)
		synctest.Wait()
		if delivered.Load() != 1 {
			t.Fatalf("cold retry delivered %d times", delivered.Load())
		}
		time.Sleep(maxRetryDelay)
		synctest.Wait()
		if delivered.Load() != 1 {
			t.Fatal("did not restore steady-state interval")
		}
	})
}

type temporaryTXTResolver struct{ calls int }

func (r *temporaryTXTResolver) LookupTXT(context.Context, string) ([]string, error) {
	r.calls++
	if r.calls < 5 {
		return nil, &net.DNSError{IsTemporary: true}
	}
	return []string{BranchPrefix}, nil
}

func TestDNSTemporaryLookupRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := new(temporaryTXTResolver)
		c := NewClient(nil, false, nil)
		c.resolver = r
		entry, err := c.resolveEntry(context.Background(), "test", EntryHash(BranchPrefix))
		if err != nil || entry == nil || r.calls != 5 {
			t.Fatalf("attempts=%d entry=%v err=%v", r.calls, entry, err)
		}
	})
}
