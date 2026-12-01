package dns

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

var log = gtronlog.NewModule("p2p/dns")

const (
	defaultSyncDelay     = 5 * time.Second
	defaultSyncInterval  = time.Hour
	defaultLookupTimeout = 5 * time.Second
	maxEntryCacheSize    = 2000
	maxSubtreeVisits     = 1024
	subtreeConcurrency   = 8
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

// Client synchronizes EIP-1459 TRON node discovery DNS trees.
type Client struct {
	treeURLs   []string
	enableIPv6 bool
	resolver   TXTResolver
	onNodes    func([]string)

	syncDelay    time.Duration
	syncInterval time.Duration

	mu    sync.Mutex
	cache map[string]Entry

	quit     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewClient creates a DNS tree discovery client for treeURLs.
func NewClient(treeURLs []string, enableIPv6 bool, onNodes func([]string)) *Client {
	urls := make([]string, 0, len(treeURLs))
	for _, u := range treeURLs {
		if trimmed := strings.TrimSpace(u); trimmed != "" {
			urls = append(urls, trimmed)
		}
	}
	return &Client{
		treeURLs:     urls,
		enableIPv6:   enableIPv6,
		resolver:     netTXTResolver{r: net.DefaultResolver},
		onNodes:      onNodes,
		syncDelay:    defaultSyncDelay,
		syncInterval: defaultSyncInterval,
		cache:        make(map[string]Entry),
		quit:         make(chan struct{}),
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
	c.stopOnce.Do(func() { close(c.quit) })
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

func (c *Client) syncOnce() {
	seen := make(map[string]struct{})
	var addrs []string
	for _, url := range c.treeURLs {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		nodes, err := c.SyncTree(ctx, url)
		cancel()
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
	if len(addrs) > 0 && c.onNodes != nil {
		c.onNodes(addrs)
	}
}

// SyncTree resolves, verifies, and collects all DNSNodes reachable from treeURL.
func (c *Client) SyncTree(ctx context.Context, treeURL string) ([]DNSNode, error) {
	if c == nil {
		return nil, nil
	}
	var out []DNSNode
	seenAddr := make(map[string]struct{})
	seenTrees := make(map[string]struct{})
	if err := c.syncTreeRecursive(ctx, treeURL, seenTrees, seenAddr, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) syncTreeRecursive(ctx context.Context, treeURL string, seenTrees, seenAddr map[string]struct{}, out *[]DNSNode) error {
	if _, ok := seenTrees[treeURL]; ok {
		return nil
	}
	seenTrees[treeURL] = struct{}{}

	link, err := ParseLinkEntry(treeURL)
	if err != nil {
		return err
	}
	root, err := c.resolveRoot(ctx, link)
	if err != nil {
		return err
	}

	nodes, _, err := c.walkSubtree(ctx, link.Domain, root.ERoot, false)
	if err != nil {
		return err
	}
	for _, n := range nodes {
		addr := n.Addr(c.enableIPv6)
		if addr == "" {
			continue
		}
		if _, ok := seenAddr[addr]; !ok {
			seenAddr[addr] = struct{}{}
			*out = append(*out, n)
		}
	}

	_, links, err := c.walkSubtree(ctx, link.Domain, root.LRoot, true)
	if err != nil {
		return err
	}
	for _, linked := range links {
		_ = c.syncTreeRecursive(ctx, linked.URL, seenTrees, seenAddr, out)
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
	for _, txt := range txts {
		if strings.HasPrefix(txt, RootPrefix) {
			return ParseRootEntry(txt, link.PubKey)
		}
	}
	return nil, fmt.Errorf("dns: no tree-root-v1 record at %q", link.Domain)
}

func (c *Client) walkSubtree(ctx context.Context, domain, rootHash string, expectLinks bool) ([]DNSNode, []*LinkEntry, error) {
	queue := []string{rootHash}
	visited := make(map[string]struct{})
	var nodes []DNSNode
	var links []*LinkEntry

	for len(queue) > 0 && len(visited) < maxSubtreeVisits {
		batch := make([]string, 0, subtreeConcurrency)
		for len(queue) > 0 && len(batch) < subtreeConcurrency && len(visited)+len(batch) < maxSubtreeVisits {
			h := queue[0]
			queue = queue[1:]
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
				return nil, nil, r.err
			}
			if r.entry == nil {
				continue
			}
			switch e := r.entry.(type) {
			case *BranchEntry:
				queue = append(queue, e.Children...)
			case *NodesEntry:
				if expectLinks {
					return nil, nil, fmt.Errorf("dns: unexpected nodes entry in link subtree %s", batch[i])
				}
				nodes = append(nodes, e.Nodes...)
			case *LinkEntry:
				if !expectLinks {
					return nil, nil, fmt.Errorf("dns: unexpected link entry in nodes subtree %s", batch[i])
				}
				links = append(links, e)
			}
		}
	}
	return nodes, links, nil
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
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		return nil, fmt.Errorf("dns: lookup %q: %w", fqdn, err)
	}

	var rawTxt string
	for _, txt := range txts {
		if strings.HasPrefix(txt, BranchPrefix) || strings.HasPrefix(txt, LinkPrefix) || strings.HasPrefix(txt, NodesPrefix) {
			rawTxt = txt
			break
		}
	}
	if rawTxt == "" {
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
	if gotHash := EntryHash(rawTxt); gotHash != hash {
		return nil, fmt.Errorf("dns: hash mismatch at %q: got %s want %s", fqdn, gotHash, hash)
	}

	c.mu.Lock()
	if len(c.cache) >= maxEntryCacheSize {
		c.cache = make(map[string]Entry)
	}
	c.cache[cacheKey] = parsed
	c.mu.Unlock()
	return parsed, nil
}
