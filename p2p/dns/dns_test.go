package dns

import (
	"context"
	"crypto/ecdsa"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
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
