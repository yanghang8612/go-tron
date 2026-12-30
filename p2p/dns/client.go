package dns

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"runtime"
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
	maxTreeNodes           = 16384
	initialRetryDelay      = 15 * time.Second
	maxRetryDelay          = 5 * time.Minute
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

type treeSeqRef struct {
	canonKey string
	domain   string
	seq      int32
}

type pinnedSeqEntry struct {
	refs   int
	seq    int32
	hasSeq bool
}

type rootEdgeTracker struct {
	resolvedEdges map[string][]string
	partialEdges  map[string][]string
	reached       map[string]struct{}
}

// Client synchronizes EIP-1459 TRON node discovery DNS trees.
type Client struct {
	treeURLs        []string
	configuredRoots map[string]struct{}
	enableIPv4      bool
	enableIPv6      bool
	localNodeID     []byte
	configuredOnly  bool
	resolver        TXTResolver
	onNodes         func([]string)

	syncDelay    time.Duration
	syncInterval time.Duration

	onDeliveryWaitHook        func()                                // optional test hook called after capturing deliveryDone under c.mu while deliveryActive is true
	onWatermarkMutationLocked func(phase string, length, limit int) // optional test hook called under c.mu immediately after seqWatermarks insert or activeRootChildren commit

	mu                 sync.Mutex
	deliveryDone       chan struct{} // closed when outermost syncOnce delivery completes (guarded by mu)
	deliveryActive     bool
	deliveryOwnerGID   uint64
	deliveryDepth      int
	cache              map[string]Entry
	treeState          map[string]cachedTreeSnapshot
	rootSeq            map[string]int32               // permanent rollback watermarks for configured root URLs
	seqWatermarks      map[string]treeSeqWatermark    // compact rollback watermarks for linked trees
	pinnedSeq          map[string]*pinnedSeqEntry     // refcounted in-flight sequence pins protecting active provenance against eviction
	activeRootEdges    map[string]map[string][]string // configured root key -> parent canonKey -> verified linked child keys
	activeRootChildren map[string]map[string]struct{} // configured root key -> derived protected non-root descendant keys
	syncGen            uint64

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
		treeURLs:           urls,
		configuredRoots:    configuredRoots,
		enableIPv4:         true,
		enableIPv6:         enableIPv6,
		resolver:           netTXTResolver{r: net.DefaultResolver},
		onNodes:            onNodes,
		syncDelay:          defaultSyncDelay,
		syncInterval:       defaultSyncInterval,
		cache:              make(map[string]Entry),
		treeState:          make(map[string]cachedTreeSnapshot),
		rootSeq:            make(map[string]int32, len(configuredRoots)),
		seqWatermarks:      make(map[string]treeSeqWatermark),
		pinnedSeq:          make(map[string]*pinnedSeqEntry),
		activeRootEdges:    make(map[string]map[string][]string, len(configuredRoots)),
		activeRootChildren: make(map[string]map[string]struct{}, len(configuredRoots)),
		ctx:                ctx,
		cancel:             cancel,
		quit:               make(chan struct{}),
	}
}

// SetEnableIPv4 configures whether local IPv4 dialing is available when
// selecting addresses from DNS leaf nodes (default true). Setting enableIPv4 to
// false on IPv6-only hosts selects IPv6 on dual-stack DNS records and filters
// out IPv4-only records, matching java-tron DnsManager / Node.java.
func (c *Client) SetEnableIPv4(enable bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.enableIPv4 = enable
	c.mu.Unlock()
}

// SetLocalNodeID excludes our own identity before the callback loses node IDs.
func (c *Client) SetLocalNodeID(id []byte) {
	c.mu.Lock()
	c.localNodeID = bytes.Clone(id)
	c.mu.Unlock()
}

// SetConfiguredOnly selects java-tron's Client.startSync policy for periodic
// discovery. The default and explicit SyncTree calls retain recursive link
// traversal for callers that use linked trees like Java's RandomIterator.
func (c *Client) SetConfiguredOnly(enabled bool) {
	c.mu.Lock()
	c.configuredOnly = enabled
	c.mu.Unlock()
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
	interval := c.syncInterval
	if interval <= 0 {
		interval = defaultSyncInterval
	}
	retry := initialRetryDelay
	for {
		delay = interval
		if !c.syncOnce() {
			delay = min(interval, retry)
			retry = min(retry*2, maxRetryDelay)
		} else {
			retry = initialRetryDelay
		}
		select {
		case <-time.After(delay):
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

func (c *Client) releasePinsAndPrune(pins map[string]struct{}) {
	c.mu.Lock()
	for k := range pins {
		if pe, ok := c.pinnedSeq[k]; ok {
			pe.refs--
			if pe.refs <= 0 {
				delete(c.pinnedSeq, k)
			}
		}
	}
	c.pruneTreeStateLocked()
	c.mu.Unlock()
}

func (c *Client) pinKeyLocked(pins map[string]struct{}, canonKey string) {
	if pins == nil || canonKey == "" {
		return
	}
	if _, already := pins[canonKey]; already {
		return
	}
	pins[canonKey] = struct{}{}
	if c.pinnedSeq == nil {
		c.pinnedSeq = make(map[string]*pinnedSeqEntry)
	}
	curSeq, haveCur := c.minSeqLocked(canonKey)
	if pe, ok := c.pinnedSeq[canonKey]; ok {
		pe.refs++
		if haveCur && (!pe.hasSeq || curSeq > pe.seq) {
			pe.seq = curSeq
			pe.hasSeq = true
		}
		return
	}
	c.pinnedSeq[canonKey] = &pinnedSeqEntry{
		refs:   1,
		seq:    curSeq,
		hasSeq: haveCur,
	}
}

func (c *Client) pruneTreeStateLocked() {
	latestGen := c.syncGen
	if len(c.treeState) > 0 {
		for k, st := range c.treeState {
			if latestGen > st.lastSeen && latestGen-st.lastSeen >= treeSnapshotRetainGens {
				if len(st.nodes) > 0 || len(st.links) > 0 || !st.incomplete {
					st.nodes = nil
					st.links = nil
					st.incomplete = true
					c.treeState[k] = st
				}
			}
		}
		for len(c.treeState) > maxTreeStateEntries {
			if !c.evictOneTreeStateLocked(latestGen) {
				break
			}
		}
	}
	c.pruneSeqWatermarksLocked(latestGen)
}

func (c *Client) activeConfiguredChildCountLocked() int {
	if len(c.activeRootChildren) == 0 {
		return 0
	}
	union := make(map[string]struct{})
	for _, children := range c.activeRootChildren {
		for k := range children {
			union[k] = struct{}{}
		}
	}
	return len(union)
}

func (c *Client) seqWatermarkLimitForActiveCountLocked(activeCount int) int {
	limit := maxSeqWatermarkEntries
	if len(c.configuredRoots) > 0 {
		// Headroom for one configured root's replacement children alongside all
		// configured roots' active child sets: (R+1)*32 (equals 128 for R<=3).
		if rootCap := (len(c.configuredRoots) + 1) * maxTreesPerSync; rootCap > limit {
			limit = rootCap
		}
		if activeCap := activeCount + maxTreesPerSync; activeCap > limit {
			limit = activeCap
		}
	}
	return limit
}

func (c *Client) seqWatermarkLimitLocked() int {
	return c.seqWatermarkLimitForActiveCountLocked(c.activeConfiguredChildCountLocked())
}

func (c *Client) isActiveConfiguredChildLocked(canonKey string) bool {
	for _, children := range c.activeRootChildren {
		if _, ok := children[canonKey]; ok {
			return true
		}
	}
	return false
}

// currentGoroutineID parses the numeric goroutine ID from the first line of
// runtime.Stack ("goroutine <id> ...") without heap allocation. Used solely
// to detect reentrant delivery ownership from synchronous onNodes callbacks.
func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) {
		return 0
	}
	b := buf[len(prefix):n]
	var id uint64
	for i := 0; i < len(b); i++ {
		ch := b[i]
		if ch < '0' || ch > '9' {
			if i == 0 {
				return 0
			}
			return id
		}
		id = id*10 + uint64(ch-'0')
	}
	return id
}

// lockWithDeliveryTurn acquires c.mu once no OTHER goroutine is in its syncOnce
// validation-through-onNodes delivery window, returning nil with c.mu HELD.
// Same-goroutine reentrant calls proceed immediately without holding any mutex
// across onNodes or DNS I/O. If ctx is cancelled before the turn is acquired
// (or is already cancelled on entry/wakeup), it returns ctx.Err() with c.mu
// UNLOCKED.
func (c *Client) lockWithDeliveryTurn(ctx context.Context, gid uint64) error {
	for {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		c.mu.Lock()
		if ctx != nil && ctx.Err() != nil {
			c.mu.Unlock()
			return ctx.Err()
		}
		if !c.deliveryActive || (gid != 0 && c.deliveryOwnerGID == gid) {
			return nil
		}
		done := c.deliveryDone
		hook := c.onDeliveryWaitHook
		c.mu.Unlock()
		if hook != nil {
			hook()
		}
		if ctx == nil {
			<-done
			continue
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// pruneSeqWatermarksLocked strictly bounds c.seqWatermarks to limit using the
// client's latest generation while preserving active linked children of
// configured roots across multi-root rotations:
//  1. Oldest entry not in activeRootChildren with lastSeen < latestGen
//  2. Oldest entry not in activeRootChildren (bounds overlapping non-configured syncs)
//  3. Oldest entry overall (defensive cap)
func (c *Client) pruneSeqWatermarksLocked(latestGen uint64) {
	c.evictSeqWatermarksToLocked(latestGen, c.seqWatermarkLimitLocked())
}

func (c *Client) evictSeqWatermarksToLocked(latestGen uint64, targetCap int) {
	c.evictSeqWatermarksWithActiveLocked(latestGen, targetCap, c.isActiveConfiguredChildLocked)
}

func (c *Client) evictSeqWatermarksWithActiveLocked(latestGen uint64, targetCap int, isActive func(string) bool) {
	if targetCap < 0 {
		targetCap = 0
	}
	if len(c.seqWatermarks) <= targetCap {
		return
	}
	pick := func(allowActiveChild, allowLatestGen bool) (string, bool) {
		var oldestKey string
		var oldestGen uint64
		found := false
		for k, wm := range c.seqWatermarks {
			if !allowActiveChild && isActive(k) {
				continue
			}
			if !allowLatestGen && wm.lastSeen >= latestGen {
				continue
			}
			if !found || wm.lastSeen < oldestGen || (wm.lastSeen == oldestGen && k < oldestKey) {
				oldestKey = k
				oldestGen = wm.lastSeen
				found = true
			}
		}
		return oldestKey, found
	}
	for len(c.seqWatermarks) > targetCap {
		if key, ok := pick(false, false); ok {
			delete(c.seqWatermarks, key)
			continue
		}
		if key, ok := pick(false, true); ok {
			delete(c.seqWatermarks, key)
			continue
		}
		if key, ok := pick(true, true); ok {
			delete(c.seqWatermarks, key)
			continue
		}
		break
	}
}

func (c *Client) validateProvenanceLocked(provenance []treeSeqRef) error {
	for _, ref := range provenance {
		minSeq, haveMin := c.minSeqLocked(ref.canonKey)
		if !haveMin {
			return fmt.Errorf("dns: sequence provenance missing for %q (seq %d)", ref.domain, ref.seq)
		}
		if ref.seq < minSeq {
			return fmt.Errorf("dns: root seq rollback at %q: got %d < last %d", ref.domain, ref.seq, minSeq)
		}
	}
	return nil
}

func (c *Client) validateProvenance(provenance []treeSeqRef) error {
	if len(provenance) == 0 {
		return nil
	}
	c.mu.Lock()
	err := c.validateProvenanceLocked(provenance)
	c.mu.Unlock()
	return err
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
	if pe, ok := c.pinnedSeq[canonKey]; ok && pe.hasSeq && (!have || pe.seq > minSeq) {
		minSeq = pe.seq
		have = true
	}
	return minSeq, have
}

func (c *Client) setSeqWatermarkNoPruneLocked(canonKey string, seq int32, gen uint64) {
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
	if hook := c.onWatermarkMutationLocked; hook != nil {
		hook("insert", len(c.seqWatermarks), c.seqWatermarkLimitLocked())
	}
}

func (c *Client) recordWatermarkLocked(canonKey string, seq int32, gen uint64) {
	if pe, ok := c.pinnedSeq[canonKey]; ok {
		if !pe.hasSeq || seq > pe.seq {
			pe.seq = seq
			pe.hasSeq = true
		}
	}
	if _, isRoot := c.configuredRoots[canonKey]; isRoot {
		if c.rootSeq == nil {
			c.rootSeq = make(map[string]int32)
		}
		if cur, ok := c.rootSeq[canonKey]; !ok || seq > cur {
			c.rootSeq[canonKey] = seq
		}
		return
	}
	if _, exists := c.seqWatermarks[canonKey]; !exists {
		if limit := c.seqWatermarkLimitLocked(); limit > 0 {
			c.evictSeqWatermarksToLocked(c.syncGen, limit-1)
		}
	}
	c.setSeqWatermarkNoPruneLocked(canonKey, seq, gen)
	c.pruneSeqWatermarksLocked(c.syncGen)
}

func uniqueChildCanonKeys(links []*LinkEntry) []string {
	if len(links) == 0 {
		return nil
	}
	out := make([]string, 0, len(links))
	seen := make(map[string]struct{}, len(links))
	for _, linked := range links {
		key := canonicalTreeKey(linked)
		if key == "" {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out
}

// commitRootEdgesLocked derives the updated protected descendant set for a
// configured root via bounded BFS (<= maxTreeDepth). Completely resolved nodes
// replace their edges authoritatively (dropping removed links immediately),
// whereas reached nodes that failed transiently or had truncated link walks
// fall back to previously verified edges (capped at maxTreesPerSync-1 carried
// descendants per root so retention stays strictly bounded).
func (c *Client) commitRootEdgesLocked(rootKey string, edges *rootEdgeTracker) map[string]struct{} {
	const maxCarriedPerRoot = maxTreesPerSync - 1
	prevEdges := c.activeRootEdges[rootKey]
	prevChildren := c.activeRootChildren[rootKey]
	newEdges := make(map[string][]string)
	newChildren := make(map[string]struct{})

	type bfsItem struct {
		key   string
		depth int
	}
	queue := []bfsItem{{key: rootKey, depth: 0}}
	visited := map[string]struct{}{rootKey: {}}
	carriedCount := 0

	// tryAddChild adds kid to the BFS graph, charging the unique carry budget
	// at most once per unique previously verified unreached non-root descendant.
	tryAddChild := func(kid string, nextDepth int, allowCarry bool) bool {
		if _, seen := visited[kid]; seen {
			return true
		}
		_, isRoot := c.configuredRoots[kid]
		_, wasReached := edges.reached[kid]
		if !wasReached {
			if !allowCarry {
				return false
			}
			if !isRoot {
				if carriedCount >= maxCarriedPerRoot {
					return false
				}
				carriedCount++
			}
		}
		visited[kid] = struct{}{}
		if !isRoot {
			newChildren[kid] = struct{}{}
		}
		queue = append(queue, bfsItem{key: kid, depth: nextDepth})
		return true
	}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.depth >= maxTreeDepth {
			continue
		}
		if resolvedKids, isResolved := edges.resolvedEdges[cur.key]; isResolved {
			var prevEdgeSet map[string]struct{}
			if pe := prevEdges[cur.key]; len(pe) > 0 {
				prevEdgeSet = make(map[string]struct{}, len(pe))
				for _, pk := range pe {
					prevEdgeSet[pk] = struct{}{}
				}
			}
			var kept []string
			for _, kid := range resolvedKids {
				_, wasReached := edges.reached[kid]
				wasPreviouslyVerified := false
				if !wasReached {
					if _, inPrevEdge := prevEdgeSet[kid]; inPrevEdge {
						wasPreviouslyVerified = true
					} else if _, inPrevChild := prevChildren[kid]; inPrevChild {
						wasPreviouslyVerified = true
					}
				}
				if !wasReached && !wasPreviouslyVerified {
					continue
				}
				if !tryAddChild(kid, cur.depth+1, wasPreviouslyVerified) {
					continue
				}
				kept = append(kept, kid)
			}
			if len(kept) > 0 {
				newEdges[cur.key] = kept
			}
			continue
		}

		// Reached node that failed transiently, had linksTruncated, or is a
		// carried-over ancestor: combine any newly discovered partial edges
		// with previously verified edges, charging maxCarriedPerRoot once per
		// unique unreached descendant.
		var candidates []string
		seenCand := make(map[string]struct{})
		for _, kid := range edges.partialEdges[cur.key] {
			if _, wasReached := edges.reached[kid]; !wasReached {
				continue
			}
			if _, dup := seenCand[kid]; !dup {
				seenCand[kid] = struct{}{}
				candidates = append(candidates, kid)
			}
		}
		for _, kid := range prevEdges[cur.key] {
			if _, dup := seenCand[kid]; !dup {
				seenCand[kid] = struct{}{}
				candidates = append(candidates, kid)
			}
		}
		var kept []string
		for _, kid := range candidates {
			if !tryAddChild(kid, cur.depth+1, true) {
				continue
			}
			kept = append(kept, kid)
		}
		if len(kept) > 0 {
			newEdges[cur.key] = kept
		}
	}

	if c.activeRootEdges == nil {
		c.activeRootEdges = make(map[string]map[string][]string)
	}
	if c.activeRootChildren == nil {
		c.activeRootChildren = make(map[string]map[string]struct{})
	}
	// If committing newChildren contracts the active child count (and therefore
	// seqWatermarkLimitLocked), evict down to the prospective limit using the
	// prospective active set BEFORE publishing the contraction so len(seqWatermarks)
	// never transiently exceeds the active limit under c.mu.
	prospectiveActive := make(map[string]struct{}, len(newChildren))
	for k := range newChildren {
		prospectiveActive[k] = struct{}{}
	}
	for rk, children := range c.activeRootChildren {
		if rk == rootKey {
			continue
		}
		for k := range children {
			prospectiveActive[k] = struct{}{}
		}
	}
	newLimit := c.seqWatermarkLimitForActiveCountLocked(len(prospectiveActive))
	if len(c.seqWatermarks) > newLimit {
		c.evictSeqWatermarksWithActiveLocked(c.syncGen, newLimit, func(k string) bool {
			_, ok := prospectiveActive[k]
			return ok
		})
	}
	c.activeRootEdges[rootKey] = newEdges
	c.activeRootChildren[rootKey] = newChildren
	if hook := c.onWatermarkMutationLocked; hook != nil {
		hook("contraction", len(c.seqWatermarks), c.seqWatermarkLimitLocked())
	}
	return newChildren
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

// syncOnce returns true only when all roots were refreshed and validated.
func (c *Client) syncOnce() bool {
	c.mu.Lock()
	configuredOnly := c.configuredOnly
	c.mu.Unlock()
	type rootSyncResult struct {
		nodes      []DNSNode
		provenance []treeSeqRef
	}
	var results []rootSyncResult
	var failed []string
	baseCtx := c.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	gen := c.nextSyncGen()
	pins := make(map[string]struct{})
	defer c.releasePinsAndPrune(pins)
	for _, url := range c.treeURLs {
		if baseCtx.Err() != nil {
			return false
		}
		ctx, cancel := context.WithTimeout(baseCtx, 30*time.Second)
		nodes, provenance, err := c.syncTreeWithGen(ctx, url, gen, pins, !configuredOnly)
		cancel()
		if baseCtx.Err() != nil {
			return false
		}
		if err != nil {
			failed = append(failed, url)
			log.Debug("DNS tree sync failed", "url", url, "err", err)
			continue
		}
		log.Info("DNS tree sync complete", "url", url, "nodes", len(nodes))
		results = append(results, rootSyncResult{nodes: nodes, provenance: provenance})
	}
	if baseCtx.Err() != nil {
		return false
	}
	// Preserve the last verified local snapshot of a failed root when
	// other roots succeed. Never republish it below a newer watermark.
	successes := len(results)
	for _, url := range failed {
		link, err := ParseLinkEntry(url)
		if err != nil {
			continue
		}
		key := canonicalTreeKey(link)
		c.mu.Lock()
		if prev, ok := c.treeState[key]; ok && !prev.incomplete && (configuredOnly || len(prev.links) == 0) {
			prev.lastSeen = max(prev.lastSeen, gen)
			c.treeState[key] = prev
			results = append(results, rootSyncResult{nodes: prev.nodes, provenance: []treeSeqRef{{canonKey: key, domain: link.Domain, seq: prev.seq}}})
		}
		c.mu.Unlock()
	}
	if successes == 0 {
		return false
	}
	validated := 0
	// Coordinate final provenance validation + onNodes delivery against cross-
	// goroutine publication and SyncTree returns via deliveryDone under c.mu.
	// Zero mutexes are held while onNodes or nested reentrant DNS I/O runs;
	// defer ensures deliveryDone is closed and state cleared even on panic.
	gid := currentGoroutineID()
	func() {
		if err := c.lockWithDeliveryTurn(baseCtx, gid); err != nil {
			return
		}
		if c.deliveryDepth == 0 {
			c.deliveryActive = true
			c.deliveryOwnerGID = gid
			c.deliveryDone = make(chan struct{})
		}
		c.deliveryDepth++
		defer func() {
			c.mu.Lock()
			c.deliveryDepth--
			if c.deliveryDepth == 0 {
				done := c.deliveryDone
				c.deliveryDone = nil
				c.deliveryActive = false
				c.deliveryOwnerGID = 0
				if done != nil {
					close(done)
				}
			}
			c.mu.Unlock()
		}()

		seen := make(map[string]struct{})
		var addrs []string
		for i, res := range results {
			if c.validateProvenanceLocked(res.provenance) != nil {
				continue
			}
			if i < successes {
				validated++
			}
			for _, n := range res.nodes {
				if len(c.localNodeID) > 0 && bytes.Equal(n.ID, c.localNodeID) {
					continue
				}
				addr := n.AddrForFamilies(c.enableIPv4, c.enableIPv6)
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
		c.mu.Unlock()
		// A validated empty set is authoritative only after a complete
		// refresh. Transient errors must not erase the last known peers.
		if baseCtx.Err() == nil && validated > 0 && (len(addrs) > 0 || validated == len(c.treeURLs)) && c.onNodes != nil {
			c.onNodes(addrs)
		}
	}()
	return validated == len(c.treeURLs)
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
	pins := make(map[string]struct{})
	defer c.releasePinsAndPrune(pins)
	nodes, _, err := c.syncTreeWithGen(ctx, treeURL, gen, pins, true)
	return nodes, err
}

func (c *Client) syncTreeWithGen(ctx context.Context, treeURL string, gen uint64, pins map[string]struct{}, followLinks bool) ([]DNSNode, []treeSeqRef, error) {
	var out []DNSNode
	var provenance []treeSeqRef
	seenAddr := make(map[string]struct{})
	seenTrees := make(map[string]struct{})
	var rootKey string
	var edges *rootEdgeTracker
	if link, err := ParseLinkEntry(treeURL); err == nil {
		rk := canonicalTreeKey(link)
		if _, isRoot := c.configuredRoots[rk]; isRoot {
			rootKey = rk
			edges = &rootEdgeTracker{
				resolvedEdges: make(map[string][]string),
				partialEdges:  make(map[string][]string),
				reached:       make(map[string]struct{}),
			}
		}
	}
	if err := c.syncTreeRecursive(ctx, treeURL, 0, followLinks, gen, seenTrees, seenAddr, edges, pins, &provenance, &out); err != nil {
		return nil, nil, err
	}
	gid := currentGoroutineID()
	if err := c.lockWithDeliveryTurn(ctx, gid); err != nil {
		return nil, nil, err
	}
	if err := c.validateProvenanceLocked(provenance); err != nil {
		c.mu.Unlock()
		return nil, nil, err
	}
	if rootKey != "" {
		newChildren := c.commitRootEdgesLocked(rootKey, edges)
		// Restore watermarks for any newly committed active children whose
		// staged watermark was evicted during overlapping rotations, evicting
		// an unprotected entry before each new insert so len(c.seqWatermarks)
		// never even momentarily exceeds seqWatermarkLimitLocked().
		limit := c.seqWatermarkLimitLocked()
		for _, ref := range provenance {
			if _, isActive := newChildren[ref.canonKey]; !isActive {
				continue
			}
			seq := ref.seq
			if curMin, haveMin := c.minSeqLocked(ref.canonKey); haveMin && curMin > seq {
				seq = curMin
			}
			if _, exists := c.seqWatermarks[ref.canonKey]; !exists && limit > 0 {
				c.evictSeqWatermarksToLocked(c.syncGen, limit-1)
			}
			c.setSeqWatermarkNoPruneLocked(ref.canonKey, seq, gen)
		}
		c.pruneSeqWatermarksLocked(c.syncGen)
	}
	c.mu.Unlock()
	return out, provenance, nil
}

func (c *Client) syncTreeRecursive(ctx context.Context, treeURL string, depth int, followLinks bool, gen uint64, seenTrees, seenAddr map[string]struct{}, edges *rootEdgeTracker, pins map[string]struct{}, provenance *[]treeSeqRef, out *[]DNSNode) error {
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
	if edges != nil {
		edges.reached[canonKey] = struct{}{}
	}

	root, err := c.resolveRoot(ctx, link)
	if err != nil {
		return err
	}

	c.mu.Lock()
	if err := c.validateProvenanceLocked(*provenance); err != nil {
		c.mu.Unlock()
		return err
	}
	minSeq, haveMinSeq := c.minSeqLocked(canonKey)
	if haveMinSeq && root.Seq < minSeq {
		c.mu.Unlock()
		return fmt.Errorf("dns: root seq rollback at %q: got %d < last %d", link.Domain, root.Seq, minSeq)
	}
	c.pinKeyLocked(pins, canonKey)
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
		if edges != nil {
			edges.resolvedEdges[canonKey] = uniqueChildCanonKeys(cachedLinks)
		}
		*provenance = append(*provenance, treeSeqRef{canonKey: canonKey, domain: link.Domain, seq: root.Seq})
		c.mu.Lock()
		enableIPv4, enableIPv6 := c.enableIPv4, c.enableIPv6
		c.mu.Unlock()
		for _, n := range cachedNodes {
			addr := n.AddrForFamilies(enableIPv4, enableIPv6)
			if addr == "" {
				continue
			}
			if _, ok := seenAddr[addr]; !ok {
				seenAddr[addr] = struct{}{}
				if len(*out) >= maxTreeNodes {
					return errors.New("dns: tree node limit exceeded")
				}
				*out = append(*out, n)
			}
		}
		if !followLinks {
			return nil
		}
		for _, linked := range cachedLinks {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := c.validateProvenance(*provenance); err != nil {
				return err
			}
			if err := c.syncTreeRecursive(ctx, linked.URL, depth+1, true, gen, seenTrees, seenAddr, edges, pins, provenance, out); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if provErr := c.validateProvenance(*provenance); provErr != nil {
					return provErr
				}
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
	linksComplete := !linksTruncated

	var pubErr error
	func() {
		gid := currentGoroutineID()
		if err := c.lockWithDeliveryTurn(ctx, gid); err != nil {
			pubErr = err
			return
		}
		defer c.mu.Unlock()

		if err := c.validateProvenanceLocked(*provenance); err != nil {
			pubErr = err
			return
		}
		minSeq, haveMinSeq = c.minSeqLocked(canonKey)
		if haveMinSeq && root.Seq < minSeq {
			pubErr = fmt.Errorf("dns: root seq rollback at %q: got %d < last %d", link.Domain, root.Seq, minSeq)
			return
		}
		if c.treeState == nil {
			c.treeState = make(map[string]cachedTreeSnapshot)
		}
		c.pinKeyLocked(pins, canonKey)
		c.recordWatermarkLocked(canonKey, root.Seq, gen)

		existing, hadExisting := c.treeState[canonKey]
		if !hadExisting {
			for len(c.treeState) >= maxTreeStateEntries {
				if !c.evictOneTreeStateLocked(c.syncGen) {
					break
				}
			}
		}
		lastSeen := gen
		if hadExisting && existing.lastSeen > lastSeen {
			lastSeen = existing.lastSeen
		}
		staleSnapshot := c.syncGen > lastSeen && c.syncGen-lastSeen >= treeSnapshotRetainGens
		switch {
		case hadExisting && existing.seq == root.Seq && !existing.incomplete && truncated:
			existing.lastSeen = lastSeen
			if staleSnapshot {
				existing.nodes = nil
				existing.links = nil
				existing.incomplete = true
			} else {
				publishNodes = existing.nodes
				publishLinks = existing.links
				linksComplete = true
			}
			c.treeState[canonKey] = existing
		case truncated || staleSnapshot:
			// Track root.Seq for rollback protection without freezing a truncated
			// or already-stale snapshot payload into treeState.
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
	}()
	if pubErr != nil {
		return pubErr
	}

	if edges != nil {
		if linksComplete {
			edges.resolvedEdges[canonKey] = uniqueChildCanonKeys(publishLinks)
		} else {
			edges.partialEdges[canonKey] = uniqueChildCanonKeys(publishLinks)
		}
	}
	*provenance = append(*provenance, treeSeqRef{canonKey: canonKey, domain: link.Domain, seq: root.Seq})
	c.mu.Lock()
	enableIPv4, enableIPv6 := c.enableIPv4, c.enableIPv6
	c.mu.Unlock()
	for _, n := range publishNodes {
		addr := n.AddrForFamilies(enableIPv4, enableIPv6)
		if addr == "" {
			continue
		}
		if _, ok := seenAddr[addr]; !ok {
			seenAddr[addr] = struct{}{}
			if len(*out) >= maxTreeNodes {
				return errors.New("dns: tree node limit exceeded")
			}
			*out = append(*out, n)
		}
	}
	if !followLinks {
		return nil
	}
	for _, linked := range publishLinks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := c.validateProvenance(*provenance); err != nil {
			return err
		}
		if err := c.syncTreeRecursive(ctx, linked.URL, depth+1, true, gen, seenTrees, seenAddr, edges, pins, provenance, out); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if provErr := c.validateProvenance(*provenance); provErr != nil {
				return provErr
			}
		}
	}
	return nil
}

// Retry temporary resolver failures up to Java LookUpTxt's five attempts.
// The parent sync deadline bounds the combined time, including backoff.
func (c *Client) lookupTXT(ctx context.Context, name string) ([]string, error) {
	const attempts = 5
	for attempt := 1; ; attempt++ {
		lctx, cancel := context.WithTimeout(ctx, defaultLookupTimeout)
		txts, err := c.resolver.LookupTXT(lctx, name)
		cancel()
		if err == nil || ctx.Err() != nil || attempt >= attempts {
			return txts, err
		}
		var dnsErr *net.DNSError
		if errors.As(err, &dnsErr) {
			if !dnsErr.IsTimeout && !dnsErr.IsTemporary {
				return nil, err
			}
		} else if !errors.Is(err, context.DeadlineExceeded) && attempt >= 2 {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (c *Client) resolveRoot(ctx context.Context, link *LinkEntry) (*RootEntry, error) {
	txts, err := c.lookupTXT(ctx, link.Domain)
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
				if len(nodes)+len(e.Nodes) > maxTreeNodes {
					return nil, nil, false, errors.New("dns: subtree node limit exceeded")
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
	txts, err := c.lookupTXT(ctx, fqdn)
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
