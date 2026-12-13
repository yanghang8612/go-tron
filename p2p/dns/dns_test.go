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
// in syncOnce() must never evict a later-visited configured root (root 2) before
// root 2's rollback check executes.
func TestMultiRootSyncOnceProtectsLaterConfiguredRootFromEviction(t *testing.T) {
	privRoot1, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	privRoot2, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	root1Domain := "zzz-root1.trondisco.test"
	root2Domain := "aaa-root2.trondisco.test" // lexically smaller than root1 to trigger worst-case tie-break
	root1URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot1.PublicKey)) + "@" + root1Domain
	root2URL := LinkPrefix + b32NoPad.EncodeToString(ethcrypto.CompressPubkey(&privRoot2.PublicKey)) + "@" + root2Domain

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

	// Now run 4 syncOnce rounds where root1 links to 30 fresh child trees each round
	// (120 distinct children total > maxTreeStateEntries=64), and in round 3 root2
	// fails transiently while root1 continues rotating 30 more children.
	childID := 0
	for round := 2; round <= 5; round++ {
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

		if round == 4 {
			// Simulate transient root2 outage during round 4 so root2.lastSeen lags.
			delete(res, root2Domain)
		} else {
			res[root2Domain] = []string{makeSignedRootRecord(t, privRoot2, r2NodesHash, emptyHash, 50)}
		}
		client.syncOnce()
	}

	// treeState must remain bounded at maxTreeStateEntries while preserving root2's seq=50 watermark.
	client.mu.Lock()
	totalLen := len(client.treeState)
	client.mu.Unlock()
	if totalLen > maxTreeStateEntries {
		t.Fatalf("len(treeState) = %d, want <= %d", totalLen, maxTreeStateEntries)
	}

	// Attempt rollback on root2 (seq 49 < 50): must be rejected!
	res[root2Domain] = []string{makeSignedRootRecord(t, privRoot2, r2NodesHash, emptyHash, 49)}
	if _, err := client.SyncTree(context.Background(), root2URL); err == nil {
		t.Fatal("expected rollback rejection on configured root2 after root1 rotated > maxTreeStateEntries children")
	}
}
