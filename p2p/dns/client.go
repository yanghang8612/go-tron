package dns

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

var log = gtronlog.NewModule("p2p/dns")

const (
	defaultSyncDelay       = 5 * time.Second
	defaultSyncInterval    = time.Hour
	defaultLookupTimeout   = 5 * time.Second
	maxEntryCacheSize      = 2000
	maxSubtreeVisits       = 1024
	subtreeConcurrency     = 8
	maxTreeDepth           = 4
	maxTreesPerSync        = 32
	maxTreeStateEntries    = 64  // bounds retained treeState snapshot keys across linked-tree rotations
	maxSeqWatermarkEntries = 128 // bounds retained inactive linked-tree rollback watermarks
	treeSnapshotRetainGens = 2   // drop cached node/link payloads for trees unseen for >= 2 syncs
)

// TXTResolver abstracts DNS TXT lookups for hermetic unit testing.
type TXTResolver interface {
	LookupTXT(ctx context.Context, name string) ([]string, error)
}

type netTXTResolver struct {
	r *net.Resolver
}

func (n netTXTResolver) LookupTXT(ctx context.Context, name string) ([]string, error) {
	return n.r.LookupTXT(ctx, name)
}

type cachedTreeSnapshot struct {
	seq        int32
	nodes      []DNSNode
	links      []*LinkEntry
	incomplete bool
	lastSeen   uint64
}

type treeSeqWatermark struct {
	seq      int32
	lastSeen uint64
}

// Client synchronizes EIP-1459 TRON node discovery DNS trees.
type Client struct {
	treeURLs        []string
	configuredRoots map[string]struct{}
	enableIPv6      bool
	resolver        TXTResolver
	onNodes         func([]string)

	syncDelay    time.Duration
	syncInterval time.Duration

	mu            sync.Mutex
	cache         map[string]Entry
	treeState     map[string]cachedTreeSnapshot
	rootSeq       map[string]int32            // permanent rollback watermarks for configured root URLs
	seqWatermarks map[string]treeSeqWatermark // compact rollback watermarks for linked trees
	syncGen       uint64

	ctx      context.Context
	cancel   context.CancelFunc
	quit     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewClient creates a DNS tree discovery client for treeURLs.
func NewClient(treeURLs []string, enableIPv6 bool, onNodes func([]string)) *Client {
	urls := make([]string, 0, len(treeURLs))
	configuredRoots := make(map[string]struct{}, len(treeURLs))
	for _, u := range treeURLs {
		if trimmed := strings.TrimSpace(u); trimmed != "" {
			urls = append(urls, trimmed)
			if link, err := ParseLinkEntry(trimmed); err == nil {
				if key := canonicalTreeKey(link); key != "" {
					configuredRoots[key] = struct{}{}
				}
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		treeURLs:        urls,
		configuredRoots: configuredRoots,
		enableIPv6:      enableIPv6,
		resolver:        netTXTResolver{r: net.DefaultResolver},
		onNodes:         onNodes,
		syncDelay:       defaultSyncDelay,
		syncInterval:    defaultSyncInterval,
		cache:           make(map[string]Entry),
		treeState:       make(map[string]cachedTreeSnapshot),
		rootSeq:         make(map[string]int32, len(configuredRoots)),
		seqWatermarks:   make(map[string]treeSeqWatermark),
		ctx:             ctx,
		cancel:          cancel,
		quit:            make(chan struct{}),
	}
}

// Start launches the periodic DNS sync loop if at least one tree URL is configured.
func (c *Client) Start() {
	if c == nil || len(c.treeURLs) == 0 {
		return
	}
	c.wg.Add(1)
	go c.syncLoop()
}

// Stop halts background DNS synchronization and waits for exit.
func (c *Client) Stop() {
	if c == nil {
		return
	}
	c.stopOnce.Do(func() {
		close(c.quit)
		if c.cancel != nil {
			c.cancel()
		}
	})
	c.wg.Wait()
}

func (c *Client) syncLoop() {
	defer c.wg.Done()
	delay := c.syncDelay
	if delay <= 0 {
		delay = time.Millisecond
	}
	select {
	case <-time.After(delay):
	case <-c.quit:
		return
	}
	c.syncOnce()

	interval := c.syncInterval
	if interval <= 0 {
		interval = defaultSyncInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.syncOnce()
		case <-c.quit:
			return
		}
	}
}

func (c *Client) nextSyncGen() uint64 {
	c.mu.Lock()
	c.syncGen++
	gen := c.syncGen
	c.mu.Unlock()
	return gen
}

func (c *Client) pruneTreeState(currentGen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.treeState) > 0 {
		for k, st := range c.treeState {
			if currentGen > st.lastSeen && currentGen-st.lastSeen >= treeSnapshotRetainGens {
				if len(st.nodes) > 0 || len(st.links) > 0 || !st.incomplete {
					st.nodes = nil
					st.links = nil
					st.incomplete = true
					c.treeState[k] = st
				}
			}
		}
		for len(c.treeState) > maxTreeStateEntries {
			if !c.evictOneTreeStateLocked(currentGen) {
				break
			}
		}
	}
	c.pruneSeqWatermarksLocked(currentGen)
}

func (c *Client) seqWatermarkLimitLocked() int {
	limit := maxSeqWatermarkEntries
	if rootCap := len(c.configuredRoots) * maxTreesPerSync; rootCap > limit {
		limit = rootCap
	}
	return limit
}

// pruneSeqWatermarksLocked bounds retained historical linked-tree rollback
// watermarks while never evicting any active current/newer-generation tree.
func (c *Client) pruneSeqWatermarksLocked(currentGen uint64) {
	limit := c.seqWatermarkLimitLocked()
	for len(c.seqWatermarks) > limit {
		var oldestKey string
		var oldestGen uint64
		found := false
		for k, wm := range c.seqWatermarks {
			if wm.lastSeen >= currentGen {
				continue
			}
			if !found || wm.lastSeen < oldestGen || (wm.lastSeen == oldestGen && k < oldestKey) {
				oldestKey = k
				oldestGen = wm.lastSeen
				found = true
			}
		}
		if !found {
			break
		}
		delete(c.seqWatermarks, oldestKey)
	}
}

func (c *Client) minSeqLocked(canonKey string) (int32, bool) {
	var minSeq int32
	have := false
	if st, ok := c.treeState[canonKey]; ok {
		minSeq = st.seq
		have = true
	}
	if rootSeq, ok := c.rootSeq[canonKey]; ok && (!have || rootSeq > minSeq) {
		minSeq = rootSeq
		have = true
	}
	if wm, ok := c.seqWatermarks[canonKey]; ok && (!have || wm.seq > minSeq) {
		minSeq = wm.seq
		have = true
	}
	return minSeq, have
}

func (c *Client) recordWatermarkLocked(canonKey string, seq int32, gen uint64) {
	if _, isRoot := c.configuredRoots[canonKey]; isRoot {
		if c.rootSeq == nil {
			c.rootSeq = make(map[string]int32)
		}
		if cur, ok := c.rootSeq[canonKey]; !ok || seq > cur {
			c.rootSeq[canonKey] = seq
		}
		return
	}
	if c.seqWatermarks == nil {
		c.seqWatermarks = make(map[string]treeSeqWatermark)
	}
	wm, ok := c.seqWatermarks[canonKey]
	if !ok {
		wm = treeSeqWatermark{seq: seq, lastSeen: gen}
	} else {
		if seq > wm.seq {
			wm.seq = seq
		}
		if gen > wm.lastSeen {
			wm.lastSeen = gen
		}
	}
	c.seqWatermarks[canonKey] = wm
	c.pruneSeqWatermarksLocked(gen)
}

// evictOneTreeStateLocked enforces the strict maxTreeStateEntries cap on
// c.treeState while prioritizing retention of configured roots and active
// current-generation snapshots:
//  1. Oldest inactive non-configured entry (lastSeen < currentGen)
//  2. Oldest non-configured entry (active linked trees still keep rollback watermarks in c.seqWatermarks)
//  3. Oldest inactive configured root (permanent rollback watermarks remain in c.rootSeq)
//  4. Oldest entry overall (permanent rollback watermarks remain in c.rootSeq)
func (c *Client) evictOneTreeStateLocked(currentGen uint64) bool {
	if len(c.treeState) == 0 {
		return false
	}
	pick := func(allowConfigured, allowCurrentGen bool) (string, bool) {
		var oldestKey string
		var oldestGen uint64
		found := false
		for k, st := range c.treeState {
			if !allowConfigured {
				if _, isRoot := c.configuredRoots[k]; isRoot {
					continue
				}
			}
			if !allowCurrentGen && st.lastSeen >= currentGen {
				continue
			}
			if !found || st.lastSeen < oldestGen || (st.lastSeen == oldestGen && k < oldestKey) {
				oldestKey = k
				oldestGen = st.lastSeen
				found = true
			}
		}
		return oldestKey, found
	}
	if key, ok := pick(false, false); ok {
		delete(c.treeState, key)
		return true
	}
	if key, ok := pick(false, true); ok {
		delete(c.treeState, key)
		return true
	}
	if key, ok := pick(true, false); ok {
		delete(c.treeState, key)
		return true
	}
	if key, ok := pick(true, true); ok {
		delete(c.treeState, key)
		return true
	}
	return false
}

func (c *Client) syncOnce() {
	seen := make(map[string]struct{})
	var addrs []string
	baseCtx := c.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	gen := c.nextSyncGen()
	defer c.pruneTreeState(gen)
	for _, url := range c.treeURLs {
		if baseCtx.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(baseCtx, 30*time.Second)
		nodes, err := c.syncTreeWithGen(ctx, url, gen)
		cancel()
		if baseCtx.Err() != nil {
			return
		}
		if err != nil {
			log.Debug("DNS tree sync failed", "url", url, "err", err)
			continue
		}
		log.Info("DNS tree sync complete", "url", url, "nodes", len(nodes))
		for _, n := range nodes {
			addr := n.Addr(c.enableIPv6)
			if addr == "" {
				continue
			}
			if _, ok := seen[addr]; ok {
				continue
			}
			seen[addr] = struct{}{}
			addrs = append(addrs, addr)
		}
	}
	if baseCtx.Err() != nil {
		return
	}
	if len(addrs) > 0 && c.onNodes != nil {
		c.onNodes(addrs)
	}
}

func canonicalTreeKey(link *LinkEntry) string {
	if link == nil || link.PubKey == nil {
		return ""
	}
	domain := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(link.Domain), "."))
	return hex.EncodeToString(ethcrypto.CompressPubkey(link.PubKey)) + "@" + domain
}

// SyncTree resolves, verifies, and collects all DNSNodes reachable from treeURL.
func (c *Client) SyncTree(ctx context.Context, treeURL string) ([]DNSNode, error) {
	if c == nil {
		return nil, nil
	}
	gen := c.nextSyncGen()
	defer c.pruneTreeState(gen)
	return c.syncTreeWithGen(ctx, treeURL, gen)
}

func (c *Client) syncTreeWithGen(ctx context.Context, treeURL string, gen uint64) ([]DNSNode, error) {
	var out []DNSNode
	seenAddr := make(map[string]struct{})
	seenTrees := make(map[string]struct{})
	if err := c.syncTreeRecursive(ctx, treeURL, 0, gen, seenTrees, seenAddr, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) syncTreeRecursive(ctx context.Context, treeURL string, depth int, gen uint64, seenTrees, seenAddr map[string]struct{}, out *[]DNSNode) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if depth > maxTreeDepth || len(seenTrees) >= maxTreesPerSync {
		return nil
	}
	link, err := ParseLinkEntry(treeURL)
	if err != nil {
		return err
	}
	canonKey := canonicalTreeKey(link)
	if _, ok := seenTrees[canonKey]; ok {
		return nil
	}
	seenTrees[canonKey] = struct{}{}

	root, err := c.resolveRoot(ctx, link)
	if err != nil {
		return err
	}

	c.mu.Lock()
	minSeq, haveMinSeq := c.minSeqLocked(canonKey)
	if haveMinSeq && root.Seq < minSeq {
		c.mu.Unlock()
		return fmt.Errorf("dns: root seq rollback at %q: got %d < last %d", link.Domain, root.Seq, minSeq)
	}
	prev, havePrev := c.treeState[canonKey]
	var cachedNodes []DNSNode
	var cachedLinks []*LinkEntry
	cacheHit := havePrev && root.Seq == prev.seq && !prev.incomplete
	if cacheHit {
		if gen > prev.lastSeen {
			prev.lastSeen = gen
			c.treeState[canonKey] = prev
		}
		c.recordWatermarkLocked(canonKey, root.Seq, gen)
		cachedNodes = prev.nodes
		cachedLinks = prev.links
	}
	c.mu.Unlock()
	if cacheHit {
		for _, n := range cachedNodes {
			addr := n.Addr(c.enableIPv6)
			if addr == "" {
				continue
			}
			if _, ok := seenAddr[addr]; !ok {
				seenAddr[addr] = struct{}{}
				*out = append(*out, n)
			}
		}
		for _, linked := range cachedLinks {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := c.syncTreeRecursive(ctx, linked.URL, depth+1, gen, seenTrees, seenAddr, out); err != nil && ctx.Err() != nil {
				return ctx.Err()
			}
		}
		return nil
	}

	nodes, _, nodesTruncated, err := c.walkSubtree(ctx, link.Domain, root.ERoot, false)
	if err != nil {
		return err
	}

	_, links, linksTruncated, err := c.walkSubtree(ctx, link.Domain, root.LRoot, true)
	if err != nil {
		return err
	}
	truncated := nodesTruncated || linksTruncated
	if truncated {
		log.Warn("DNS subtree walk truncated at visit limit",
			"domain", link.Domain, "seq", root.Seq, "limit", maxSubtreeVisits)
	}

	publishNodes := nodes
	publishLinks := links

	c.mu.Lock()
	minSeq, haveMinSeq = c.minSeqLocked(canonKey)
	if haveMinSeq && root.Seq < minSeq {
		c.mu.Unlock()
		return fmt.Errorf("dns: root seq rollback at %q: got %d < last %d", link.Domain, root.Seq, minSeq)
	}
	if c.treeState == nil {
		c.treeState = make(map[string]cachedTreeSnapshot)
	}
	c.recordWatermarkLocked(canonKey, root.Seq, gen)

	existing, hadExisting := c.treeState[canonKey]
	if !hadExisting {
		for len(c.treeState) >= maxTreeStateEntries {
			if !c.evictOneTreeStateLocked(gen) {
				break
			}
		}
	}
	lastSeen := gen
	if hadExisting && existing.lastSeen > lastSeen {
		lastSeen = existing.lastSeen
	}
	switch {
	case hadExisting && existing.seq == root.Seq && !existing.incomplete && truncated:
		existing.lastSeen = lastSeen
		c.treeState[canonKey] = existing
		publishNodes = existing.nodes
		publishLinks = existing.links
	case truncated:
		// Track root.Seq for rollback protection without freezing a truncated
		// snapshot as complete on subsequent refreshes.
		c.treeState[canonKey] = cachedTreeSnapshot{
			seq:        root.Seq,
			incomplete: true,
			lastSeen:   lastSeen,
		}
	default:
		c.treeState[canonKey] = cachedTreeSnapshot{
			seq:        root.Seq,
			nodes:      append([]DNSNode(nil), nodes...),
			links:      append([]*LinkEntry(nil), links...),
			incomplete: false,
			lastSeen:   lastSeen,
		}
	}
	c.mu.Unlock()

	for _, n := range publishNodes {
		addr := n.Addr(c.enableIPv6)
		if addr == "" {
			continue
		}
		if _, ok := seenAddr[addr]; !ok {
			seenAddr[addr] = struct{}{}
			*out = append(*out, n)
		}
	}
	for _, linked := range publishLinks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := c.syncTreeRecursive(ctx, linked.URL, depth+1, gen, seenTrees, seenAddr, out); err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func (c *Client) resolveRoot(ctx context.Context, link *LinkEntry) (*RootEntry, error) {
	lctx, cancel := context.WithTimeout(ctx, defaultLookupTimeout)
	defer cancel()
	txts, err := c.resolver.LookupTXT(lctx, link.Domain)
	if err != nil {
		return nil, fmt.Errorf("dns: lookup root %q: %w", link.Domain, err)
	}
	var lastErr error
	for _, txt := range txts {
		if !strings.HasPrefix(txt, RootPrefix) {
			continue
		}
		root, parseErr := ParseRootEntry(txt, link.PubKey)
		if parseErr == nil {
			return root, nil
		}
		lastErr = parseErr
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("dns: no tree-root-v1 record at %q", link.Domain)
}

func (c *Client) walkSubtree(ctx context.Context, domain, rootHash string, expectLinks bool) ([]DNSNode, []*LinkEntry, bool, error) {
	var queue []string
	queued := make(map[string]struct{})
	if rootHash != "" {
		queue = []string{rootHash}
		queued[rootHash] = struct{}{}
	}
	visited := make(map[string]struct{})
	var nodes []DNSNode
	var links []*LinkEntry
	truncated := false

	for len(queue) > 0 && len(visited) < maxSubtreeVisits {
		if ctx.Err() != nil {
			return nil, nil, false, ctx.Err()
		}
		batch := make([]string, 0, subtreeConcurrency)
		for len(queue) > 0 && len(batch) < subtreeConcurrency && len(visited) < maxSubtreeVisits {
			h := queue[0]
			queue = queue[1:]
			delete(queued, h)
			if h == "" {
				continue
			}
			if _, seen := visited[h]; seen {
				continue
			}
			visited[h] = struct{}{}
			batch = append(batch, h)
		}
		if len(batch) == 0 {
			continue
		}

		type resItem struct {
			entry Entry
			err   error
		}
		results := make([]resItem, len(batch))
		var wg sync.WaitGroup
		wg.Add(len(batch))
		for i, h := range batch {
			go func(idx int, hash string) {
				defer wg.Done()
				e, err := c.resolveEntry(ctx, domain, hash)
				results[idx] = resItem{entry: e, err: err}
			}(i, h)
		}
		wg.Wait()

		for i, r := range results {
			if r.err != nil {
				return nil, nil, false, r.err
			}
			if r.entry == nil {
				continue
			}
			switch e := r.entry.(type) {
			case *BranchEntry:
				for _, child := range e.Children {
					if child == "" {
						continue
					}
					if _, seen := visited[child]; seen {
						continue
					}
					if _, inQueue := queued[child]; inQueue {
						continue
					}
					if len(visited)+len(queue) >= maxSubtreeVisits {
						truncated = true
						break
					}
					queued[child] = struct{}{}
					queue = append(queue, child)
				}
			case *NodesEntry:
				if expectLinks {
					return nil, nil, false, fmt.Errorf("dns: unexpected nodes entry in link subtree %s", batch[i])
				}
				nodes = append(nodes, e.Nodes...)
			case *LinkEntry:
				if !expectLinks {
					return nil, nil, false, fmt.Errorf("dns: unexpected link entry in nodes subtree %s", batch[i])
				}
				links = append(links, e)
			}
		}
	}
	if len(queue) > 0 {
		truncated = true
	}
	return nodes, links, truncated, nil
}

func (c *Client) resolveEntry(ctx context.Context, domain, hash string) (Entry, error) {
	if !IsValidHash(hash) {
		return nil, fmt.Errorf("dns: invalid entry hash %q", hash)
	}
	cacheKey := domain + ":" + hash
	c.mu.Lock()
	if e, ok := c.cache[cacheKey]; ok {
		c.mu.Unlock()
		return e, nil
	}
	c.mu.Unlock()

	fqdn := hash + "." + domain
	var txts []string
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		lctx, cancel := context.WithTimeout(ctx, defaultLookupTimeout)
		txts, err = c.resolver.LookupTXT(lctx, fqdn)
		cancel()
		if err == nil || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err != nil {
		return nil, fmt.Errorf("dns: lookup %q: %w", fqdn, err)
	}

	var rawTxt string
	var matchedPrefix bool
	for _, txt := range txts {
		if !(strings.HasPrefix(txt, BranchPrefix) || strings.HasPrefix(txt, LinkPrefix) || strings.HasPrefix(txt, NodesPrefix)) {
			continue
		}
		matchedPrefix = true
		if EntryHash(txt) == hash {
			rawTxt = txt
			break
		}
	}
	if rawTxt == "" {
		if matchedPrefix {
			return nil, fmt.Errorf("dns: hash mismatch at %q", fqdn)
		}
		return nil, fmt.Errorf("dns: no valid entry at %q", fqdn)
	}

	var parsed Entry
	switch {
	case strings.HasPrefix(rawTxt, BranchPrefix):
		parsed, err = ParseBranchEntry(rawTxt)
	case strings.HasPrefix(rawTxt, LinkPrefix):
		parsed, err = ParseLinkEntry(rawTxt)
	case strings.HasPrefix(rawTxt, NodesPrefix):
		parsed, err = ParseNodesEntry(rawTxt)
	}
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if len(c.cache) >= maxEntryCacheSize {
		// Evict a bounded 25% slice rather than wiping the whole cache.
		targetEvict := maxEntryCacheSize / 4
		for k := range c.cache {
			delete(c.cache, k)
			targetEvict--
			if targetEvict <= 0 {
				break
			}
		}
	}
	c.cache[cacheKey] = parsed
	c.mu.Unlock()
	return parsed, nil
}
