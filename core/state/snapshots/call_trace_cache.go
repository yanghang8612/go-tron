package snapshots

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

const (
	defaultCallTraceMaxReaders        = 64
	defaultCallTraceRoutingMaxReaders = 16
	defaultCallTraceMaxBytes          = 64 << 20
)

type callTraceCacheKey struct {
	path     string
	checksum string
}

type cachedCallTraceSeg struct {
	key      callTraceCacheKey
	physPath string
	seg      *CallTraceSegment
	charge   int
	refs     int
	retired  bool
	closed   bool
}

type cachedCallTraceRouting struct {
	key      callTraceCacheKey
	physPath string
	reader   *CallTraceRoutingReader
	charge   int
	refs     int
	retired  bool
	closed   bool
}

// callTraceReaderCache bounds open read-only .cti and .ctr file descriptors
// and estimated Go heap memory (including lazily loaded blockTxTable arrays)
// with reference-counted LRU eviction so concurrent queries never race with
// manifest advancement or Close.
type callTraceReaderCache struct {
	dir        string
	maxSegs    int
	maxRouting int
	maxBytes   int

	mu              sync.Mutex
	closed          bool
	evictEpoch      uint64
	retiringPaths   map[string]int
	segMap          map[callTraceCacheKey]*list.Element
	segLRU          *list.List
	segBytes        int
	routingMap      map[callTraceCacheKey]*list.Element
	routingLRU      *list.List
	routingBytes    int
	retiredSegs     map[*cachedCallTraceSeg]struct{}
	retiredRoutings map[*cachedCallTraceRouting]struct{}
	retiredBytes    int

	hits      uint64
	misses    uint64
	evictions uint64
}

func makeOnceRelease(fn func()) func() {
	var once sync.Once
	return func() { once.Do(fn) }
}

func newCallTraceReaderCache(dir string, maxSegs, maxRouting int) *callTraceReaderCache {
	return newCallTraceReaderCacheWithBudget(dir, maxSegs, maxRouting, defaultCallTraceMaxBytes)
}

func newCallTraceReaderCacheWithBudget(dir string, maxSegs, maxRouting, maxBytes int) *callTraceReaderCache {
	if maxSegs == 0 {
		maxSegs = defaultCallTraceMaxReaders
	}
	if maxRouting == 0 {
		maxRouting = defaultCallTraceRoutingMaxReaders
	}
	if maxBytes == 0 {
		maxBytes = defaultCallTraceMaxBytes
	}
	return &callTraceReaderCache{
		dir:             dir,
		maxSegs:         maxSegs,
		maxRouting:      maxRouting,
		maxBytes:        maxBytes,
		retiringPaths:   make(map[string]int),
		segMap:          make(map[callTraceCacheKey]*list.Element),
		segLRU:          list.New(),
		routingMap:      make(map[callTraceCacheKey]*list.Element),
		routingLRU:      list.New(),
		retiredSegs:     make(map[*cachedCallTraceSeg]struct{}),
		retiredRoutings: make(map[*cachedCallTraceRouting]struct{}),
	}
}

func (c *callTraceReaderCache) pathIdentity(relPath string) string {
	if c == nil || relPath == "" {
		return relPath
	}
	if c.dir == "" {
		return filepath.ToSlash(filepath.Clean(relPath))
	}
	return pendingOutputPathKey(c.dir, relPath)
}

func (c *callTraceReaderCache) isPathRetiringLocked(relPath, physPath string) bool {
	if len(c.retiringPaths) == 0 {
		return false
	}
	if relPath != "" {
		if c.retiringPaths[relPath] > 0 {
			return true
		}
		if norm := filepath.ToSlash(relPath); norm != relPath && c.retiringPaths[norm] > 0 {
			return true
		}
	}
	if physPath != "" && physPath != relPath && c.retiringPaths[physPath] > 0 {
		return true
	}
	return false
}

func callTracePathMatches(keyPath, entryPhys, relPath, normRel, physPath string) bool {
	if keyPath == relPath || filepath.ToSlash(keyPath) == normRel {
		return true
	}
	if physPath != "" && (entryPhys == physPath || keyPath == physPath || filepath.ToSlash(keyPath) == physPath) {
		return true
	}
	return false
}

func (c *callTraceReaderCache) inheritRetiringPaths(active map[string]int) {
	if c == nil || len(active) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.retiringPaths == nil {
		c.retiringPaths = make(map[string]int, len(active))
	}
	for p, count := range active {
		if p == "" || count <= 0 {
			continue
		}
		c.retiringPaths[p] += count
	}
}

func (c *callTraceReaderCache) totalBytesLocked() int {
	return c.segBytes + c.routingBytes
}

func (c *callTraceReaderCache) updateMetricsLocked() {
	immutableCacheCallTraceOpenFDs.Update(int64(len(c.segMap) + len(c.routingMap)))
	immutableCacheCallTraceBytes.Update(int64(c.totalBytesLocked()))
	immutableCacheCallTraceRetiredBytes.Update(int64(c.retiredBytes))
}

func (c *callTraceReaderCache) syncSegChargeLocked(entry *cachedCallTraceSeg) {
	if entry == nil || entry.seg == nil {
		return
	}
	next := entry.seg.CachedBytes()
	if next == entry.charge {
		return
	}
	delta := next - entry.charge
	entry.charge = next
	if entry.retired {
		c.retiredBytes += delta
		if c.retiredBytes < 0 {
			c.retiredBytes = 0
		}
	} else {
		c.segBytes += delta
		if c.segBytes < 0 {
			c.segBytes = 0
		}
	}
}

func (c *callTraceReaderCache) syncRoutingChargeLocked(entry *cachedCallTraceRouting) {
	if entry == nil || entry.reader == nil {
		return
	}
	next := entry.reader.CachedBytes()
	if next == entry.charge {
		return
	}
	delta := next - entry.charge
	entry.charge = next
	if entry.retired {
		c.retiredBytes += delta
		if c.retiredBytes < 0 {
			c.retiredBytes = 0
		}
	} else {
		c.routingBytes += delta
		if c.routingBytes < 0 {
			c.routingBytes = 0
		}
	}
}

func (c *callTraceReaderCache) retireSegLocked(elem *list.Element, evictedSegs *[]*CallTraceSegment) {
	old := elem.Value.(*cachedCallTraceSeg)
	c.segLRU.Remove(elem)
	delete(c.segMap, old.key)
	c.segBytes -= old.charge
	if c.segBytes < 0 {
		c.segBytes = 0
	}
	old.retired = true
	if old.refs == 0 {
		if !old.closed {
			old.closed = true
			*evictedSegs = append(*evictedSegs, old.seg)
		}
		return
	}
	c.retiredSegs[old] = struct{}{}
	c.retiredBytes += old.charge
}

func (c *callTraceReaderCache) retireRoutingLocked(elem *list.Element, evictedRoutings *[]*CallTraceRoutingReader) {
	old := elem.Value.(*cachedCallTraceRouting)
	c.routingLRU.Remove(elem)
	delete(c.routingMap, old.key)
	c.routingBytes -= old.charge
	if c.routingBytes < 0 {
		c.routingBytes = 0
	}
	old.retired = true
	if old.refs == 0 {
		if !old.closed {
			old.closed = true
			*evictedRoutings = append(*evictedRoutings, old.reader)
		}
		return
	}
	c.retiredRoutings[old] = struct{}{}
	c.retiredBytes += old.charge
}

func oldestEvictableSegElem(lru *list.List) *list.Element {
	for elem := lru.Back(); elem != nil; elem = elem.Prev() {
		if elem.Value.(*cachedCallTraceSeg).refs == 0 {
			return elem
		}
	}
	return lru.Back()
}

func oldestEvictableRoutingElem(lru *list.List) *list.Element {
	for elem := lru.Back(); elem != nil; elem = elem.Prev() {
		if elem.Value.(*cachedCallTraceRouting).refs == 0 {
			return elem
		}
	}
	return lru.Back()
}

// evictOverBudgetLocked enforces reader caps and the shared byte budget.
// To prevent large .cti segments (up to ~16 MiB lazy blockTxTable) from
// thrashing tiny hot .ctr routing shards, unreferenced .cti entries are always
// evicted before .ctr routing entries when trimming for maxBytes. Within each
// LRU, unreferenced (refs == 0) entries are evicted before actively borrowed
// entries to avoid duplicating open readers while callers hold references.
func (c *callTraceReaderCache) evictOverBudgetLocked(evictedSegs *[]*CallTraceSegment, evictedRoutings *[]*CallTraceRoutingReader) {
	for c.maxSegs > 0 && c.segLRU.Len() > c.maxSegs {
		victim := oldestEvictableSegElem(c.segLRU)
		if victim == nil {
			break
		}
		c.retireSegLocked(victim, evictedSegs)
		c.evictions++
		immutableCacheEvictions.Inc(1)
	}
	for c.maxRouting > 0 && c.routingLRU.Len() > c.maxRouting {
		victim := oldestEvictableRoutingElem(c.routingLRU)
		if victim == nil {
			break
		}
		c.retireRoutingLocked(victim, evictedRoutings)
		c.evictions++
		immutableCacheEvictions.Inc(1)
	}
	if c.maxBytes <= 0 {
		return
	}
	for elem := c.segLRU.Front(); elem != nil; elem = elem.Next() {
		c.syncSegChargeLocked(elem.Value.(*cachedCallTraceSeg))
	}
	for elem := c.routingLRU.Front(); elem != nil; elem = elem.Next() {
		c.syncRoutingChargeLocked(elem.Value.(*cachedCallTraceRouting))
	}
	for c.totalBytesLocked() > c.maxBytes && c.segLRU.Len() > 0 {
		victim := oldestEvictableSegElem(c.segLRU)
		if victim == nil {
			break
		}
		c.retireSegLocked(victim, evictedSegs)
		c.evictions++
		immutableCacheEvictions.Inc(1)
	}
	for c.totalBytesLocked() > c.maxBytes && c.routingLRU.Len() > 0 {
		victim := oldestEvictableRoutingElem(c.routingLRU)
		if victim == nil {
			break
		}
		c.retireRoutingLocked(victim, evictedRoutings)
		c.evictions++
		immutableCacheEvictions.Inc(1)
	}
}

func (c *callTraceReaderCache) stats() (hits, misses uint64, openFDs, residentBytes, retiredFDs, retiredBytes int, evictions uint64) {
	if c == nil {
		return 0, 0, 0, 0, 0, 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for elem := c.segLRU.Front(); elem != nil; elem = elem.Next() {
		c.syncSegChargeLocked(elem.Value.(*cachedCallTraceSeg))
	}
	for entry := range c.retiredSegs {
		c.syncSegChargeLocked(entry)
	}
	for elem := c.routingLRU.Front(); elem != nil; elem = elem.Next() {
		c.syncRoutingChargeLocked(elem.Value.(*cachedCallTraceRouting))
	}
	for entry := range c.retiredRoutings {
		c.syncRoutingChargeLocked(entry)
	}
	c.updateMetricsLocked()
	return c.hits, c.misses, len(c.segMap) + len(c.routingMap), c.totalBytesLocked(), len(c.retiredSegs) + len(c.retiredRoutings), c.retiredBytes, c.evictions
}

func (c *callTraceReaderCache) borrowSegment(ref SegmentRef) (*CallTraceSegment, func(), error) {
	key := callTraceCacheKey{path: ref.Path, checksum: ref.Checksum}
	c.mu.Lock()
	disabled := c.closed || c.maxSegs < 0 || c.maxBytes < 0
	openEpoch := c.evictEpoch
	if !disabled {
		if elem, ok := c.segMap[key]; ok {
			entry := elem.Value.(*cachedCallTraceSeg)
			if !c.isPathRetiringLocked(ref.Path, entry.physPath) {
				c.syncSegChargeLocked(entry)
				entry.refs++
				c.segLRU.MoveToFront(elem)
				c.hits++
				immutableCacheCallTraceHits.Inc(1)
				c.updateMetricsLocked()
				c.mu.Unlock()
				return entry.seg, makeOnceRelease(func() { c.releaseSegment(entry) }), nil
			}
		}
	}
	c.misses++
	immutableCacheCallTraceMisses.Inc(1)
	c.mu.Unlock()

	physPath := c.pathIdentity(ref.Path)
	seg, err := OpenCallTraceSegment(c.dir, ref)
	if err != nil {
		return nil, nil, err
	}
	charge := seg.CachedBytes()

	var evictedSegs []*CallTraceSegment
	var evictedRoutings []*CallTraceRoutingReader

	c.mu.Lock()
	if c.closed || c.maxSegs < 0 || c.maxBytes < 0 || c.evictEpoch != openEpoch || c.isPathRetiringLocked(ref.Path, physPath) || (c.maxBytes > 0 && charge > c.maxBytes) {
		c.mu.Unlock()
		return seg, makeOnceRelease(func() { _ = seg.Close() }), nil
	}
	if elem, ok := c.segMap[key]; ok {
		entry := elem.Value.(*cachedCallTraceSeg)
		c.syncSegChargeLocked(entry)
		entry.refs++
		c.segLRU.MoveToFront(elem)
		c.updateMetricsLocked()
		c.mu.Unlock()
		_ = seg.Close()
		return entry.seg, makeOnceRelease(func() { c.releaseSegment(entry) }), nil
	}
	entry := &cachedCallTraceSeg{key: key, physPath: physPath, seg: seg, charge: charge, refs: 1}
	elem := c.segLRU.PushFront(entry)
	c.segMap[key] = elem
	c.segBytes += charge
	c.evictOverBudgetLocked(&evictedSegs, &evictedRoutings)
	c.updateMetricsLocked()
	c.mu.Unlock()

	for _, s := range evictedSegs {
		_ = s.Close()
	}
	for _, r := range evictedRoutings {
		_ = r.Close()
	}
	return entry.seg, makeOnceRelease(func() { c.releaseSegment(entry) }), nil
}

func (c *callTraceReaderCache) releaseSegment(entry *cachedCallTraceSeg) {
	var toClose []*CallTraceSegment
	var toCloseRoutings []*CallTraceRoutingReader
	c.mu.Lock()
	if entry.refs <= 0 {
		c.mu.Unlock()
		return
	}
	c.syncSegChargeLocked(entry)
	entry.refs--
	if entry.refs == 0 && entry.retired {
		delete(c.retiredSegs, entry)
		c.retiredBytes -= entry.charge
		if c.retiredBytes < 0 {
			c.retiredBytes = 0
		}
		if !entry.closed {
			entry.closed = true
			toClose = append(toClose, entry.seg)
		}
	} else if !entry.retired && c.maxBytes > 0 && c.totalBytesLocked() > c.maxBytes {
		// Re-enforce byte budget immediately if ensureBlockTxTable() expanded
		// resident memory while this segment was borrowed.
		c.evictOverBudgetLocked(&toClose, &toCloseRoutings)
	}
	c.updateMetricsLocked()
	c.mu.Unlock()
	for _, s := range toClose {
		_ = s.Close()
	}
	for _, r := range toCloseRoutings {
		_ = r.Close()
	}
}

func (c *callTraceReaderCache) borrowRouting(ref SegmentRef) (*CallTraceRoutingReader, func(), error) {
	key := callTraceCacheKey{path: ref.Path, checksum: ref.Checksum}
	c.mu.Lock()
	disabled := c.closed || c.maxRouting < 0 || c.maxBytes < 0
	openEpoch := c.evictEpoch
	if !disabled {
		if elem, ok := c.routingMap[key]; ok {
			entry := elem.Value.(*cachedCallTraceRouting)
			if !c.isPathRetiringLocked(ref.Path, entry.physPath) {
				c.syncRoutingChargeLocked(entry)
				entry.refs++
				c.routingLRU.MoveToFront(elem)
				c.hits++
				immutableCacheCallTraceHits.Inc(1)
				c.updateMetricsLocked()
				c.mu.Unlock()
				return entry.reader, makeOnceRelease(func() { c.releaseRouting(entry) }), nil
			}
		}
	}
	c.misses++
	immutableCacheCallTraceMisses.Inc(1)
	c.mu.Unlock()

	physPath := c.pathIdentity(ref.Path)
	reader, err := OpenCallTraceRouting(c.dir, ref)
	if err != nil {
		return nil, nil, err
	}
	charge := reader.CachedBytes()

	var evictedSegs []*CallTraceSegment
	var evictedRoutings []*CallTraceRoutingReader
	c.mu.Lock()
	if c.closed || c.maxRouting < 0 || c.maxBytes < 0 || c.evictEpoch != openEpoch || c.isPathRetiringLocked(ref.Path, physPath) || (c.maxBytes > 0 && charge > c.maxBytes) {
		c.mu.Unlock()
		return reader, makeOnceRelease(func() { _ = reader.Close() }), nil
	}
	if elem, ok := c.routingMap[key]; ok {
		entry := elem.Value.(*cachedCallTraceRouting)
		c.syncRoutingChargeLocked(entry)
		entry.refs++
		c.routingLRU.MoveToFront(elem)
		c.updateMetricsLocked()
		c.mu.Unlock()
		_ = reader.Close()
		return entry.reader, makeOnceRelease(func() { c.releaseRouting(entry) }), nil
	}
	entry := &cachedCallTraceRouting{key: key, physPath: physPath, reader: reader, charge: charge, refs: 1}
	elem := c.routingLRU.PushFront(entry)
	c.routingMap[key] = elem
	c.routingBytes += charge
	c.evictOverBudgetLocked(&evictedSegs, &evictedRoutings)
	c.updateMetricsLocked()
	c.mu.Unlock()
	for _, s := range evictedSegs {
		_ = s.Close()
	}
	for _, r := range evictedRoutings {
		_ = r.Close()
	}
	return entry.reader, makeOnceRelease(func() { c.releaseRouting(entry) }), nil
}

func (c *callTraceReaderCache) releaseRouting(entry *cachedCallTraceRouting) {
	var toClose []*CallTraceRoutingReader
	var toCloseSegs []*CallTraceSegment
	c.mu.Lock()
	if entry.refs <= 0 {
		c.mu.Unlock()
		return
	}
	c.syncRoutingChargeLocked(entry)
	entry.refs--
	if entry.refs == 0 && entry.retired {
		delete(c.retiredRoutings, entry)
		c.retiredBytes -= entry.charge
		if c.retiredBytes < 0 {
			c.retiredBytes = 0
		}
		if !entry.closed {
			entry.closed = true
			toClose = append(toClose, entry.reader)
		}
	} else if !entry.retired && c.maxBytes > 0 && c.totalBytesLocked() > c.maxBytes {
		c.evictOverBudgetLocked(&toCloseSegs, &toClose)
	}
	c.updateMetricsLocked()
	c.mu.Unlock()
	for _, s := range toCloseSegs {
		_ = s.Close()
	}
	for _, r := range toClose {
		_ = r.Close()
	}
}

func (c *callTraceReaderCache) evictMatchingLocked(relPath, physPath string, closeSegs *[]*CallTraceSegment, closeRoutings *[]*CallTraceRoutingReader) {
	norm := filepath.ToSlash(relPath)
	for k, elem := range c.segMap {
		entry := elem.Value.(*cachedCallTraceSeg)
		if callTracePathMatches(k.path, entry.physPath, relPath, norm, physPath) {
			c.retireSegLocked(elem, closeSegs)
		}
	}
	for k, elem := range c.routingMap {
		entry := elem.Value.(*cachedCallTraceRouting)
		if callTracePathMatches(k.path, entry.physPath, relPath, norm, physPath) {
			c.retireRoutingLocked(elem, closeRoutings)
		}
	}
}

func (c *callTraceReaderCache) EvictPath(relPath string) {
	if c == nil || relPath == "" {
		return
	}
	c.evictPathWithPhys(relPath, c.pathIdentity(relPath))
}

func (c *callTraceReaderCache) evictPathWithPhys(relPath, physPath string) {
	if c == nil || relPath == "" {
		return
	}
	var closeSegs []*CallTraceSegment
	var closeRoutings []*CallTraceRoutingReader

	c.mu.Lock()
	c.evictEpoch++
	c.evictMatchingLocked(relPath, physPath, &closeSegs, &closeRoutings)
	c.updateMetricsLocked()
	c.mu.Unlock()

	for _, s := range closeSegs {
		_ = s.Close()
	}
	for _, r := range closeRoutings {
		_ = r.Close()
	}
}

func (c *callTraceReaderCache) beginEvictPath(relPath, physPath string) (entered bool) {
	if c == nil || relPath == "" {
		return false
	}
	var closeSegs []*CallTraceSegment
	var closeRoutings []*CallTraceRoutingReader
	completed := false
	defer func() {
		for _, s := range closeSegs {
			_ = s.Close()
		}
		for _, r := range closeRoutings {
			_ = r.Close()
		}
		if entered && !completed {
			c.endEvictPath(relPath, physPath)
		}
	}()

	func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed {
			return
		}
		if c.retiringPaths == nil {
			c.retiringPaths = make(map[string]int)
		}
		c.retiringPaths[relPath]++
		if physPath != "" && physPath != relPath {
			c.retiringPaths[physPath]++
		}
		c.evictEpoch++
		entered = true
		c.evictMatchingLocked(relPath, physPath, &closeSegs, &closeRoutings)
		c.updateMetricsLocked()
	}()
	if !entered {
		return false
	}
	completed = true
	return true
}

func (c *callTraceReaderCache) endEvictPath(relPath, physPath string) {
	if c == nil || relPath == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.evictEpoch++
	for _, p := range []string{relPath, physPath} {
		if p == "" {
			continue
		}
		if n := c.retiringPaths[p]; n <= 1 {
			delete(c.retiringPaths, p)
		} else {
			c.retiringPaths[p] = n - 1
		}
		if physPath == relPath {
			break
		}
	}
}

func (c *callTraceReaderCache) PruneToManifest(manifest *Manifest) {
	if c == nil {
		return
	}
	activeSegs := make(map[callTraceCacheKey]struct{})
	activeRoutings := make(map[callTraceCacheKey]struct{})
	if manifest != nil {
		for _, ref := range manifest.Segments {
			switch ref.Kind {
			case SegmentCallTraceIndex:
				activeSegs[callTraceCacheKey{path: ref.Path, checksum: ref.Checksum}] = struct{}{}
			case SegmentCallTraceRouting:
				activeRoutings[callTraceCacheKey{path: ref.Path, checksum: ref.Checksum}] = struct{}{}
			}
		}
	}
	var closeSegs []*CallTraceSegment
	var closeRoutings []*CallTraceRoutingReader

	c.mu.Lock()
	c.evictEpoch++
	for k, elem := range c.segMap {
		if _, keep := activeSegs[k]; !keep {
			c.retireSegLocked(elem, &closeSegs)
		}
	}
	for k, elem := range c.routingMap {
		if _, keep := activeRoutings[k]; !keep {
			c.retireRoutingLocked(elem, &closeRoutings)
		}
	}
	c.updateMetricsLocked()
	c.mu.Unlock()

	for _, s := range closeSegs {
		_ = s.Close()
	}
	for _, r := range closeRoutings {
		_ = r.Close()
	}
}

func (c *callTraceReaderCache) Close() error {
	if c == nil {
		return nil
	}
	var closeSegs []*CallTraceSegment
	var closeRoutings []*CallTraceRoutingReader

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.evictEpoch++
	clear(c.retiringPaths)
	for _, elem := range c.segMap {
		c.retireSegLocked(elem, &closeSegs)
	}
	c.segLRU.Init()
	for _, elem := range c.routingMap {
		c.retireRoutingLocked(elem, &closeRoutings)
	}
	c.routingLRU.Init()
	c.updateMetricsLocked()
	c.mu.Unlock()

	var firstErr error
	for _, s := range closeSegs {
		if err := s.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, r := range closeRoutings {
		if err := r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ── Manager implements rawdb.CallTraceColdReader ─────────────────────────────

var _ rawdb.CallTraceColdReader = (*Manager)(nil)

func (m *Manager) openCallTraceSegment(ref SegmentRef) (*CallTraceSegment, func(), error) {
	if c := m.getImmutableReadCache(); c != nil && c.callTrace != nil {
		return c.callTrace.borrowSegment(ref)
	}
	seg, err := OpenCallTraceSegment(m.dir, ref)
	if err != nil {
		return nil, nil, err
	}
	return seg, func() { _ = seg.Close() }, nil
}

func (m *Manager) openCallTraceRouting(ref SegmentRef) (*CallTraceRoutingReader, func(), error) {
	if c := m.getImmutableReadCache(); c != nil && c.callTrace != nil {
		return c.callTrace.borrowRouting(ref)
	}
	r, err := OpenCallTraceRouting(m.dir, ref)
	if err != nil {
		return nil, nil, err
	}
	return r, func() { _ = r.Close() }, nil
}

// CallTraceColdCoverage returns the contiguous cold .cti block coverage from
// the current manifest (or false when no cold .cti segments are published).
func (m *Manager) CallTraceColdCoverage() (uint64, uint64, bool, error) {
	if m == nil {
		return 0, 0, false, nil
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return 0, 0, false, err
	}
	segs := manifest.CallTraceIndexSegments()
	if len(segs) == 0 {
		return 0, 0, false, nil
	}
	from := segs[0].FromTxNum
	to := segs[0].ToTxNum
	for i := 1; i < len(segs); i++ {
		if segs[i].FromTxNum > to+1 {
			// Non-contiguous gap: fail closed by reporting error so callers
			// never treat a gapped cold manifest as continuous coverage.
			return 0, 0, false, fmt.Errorf("snapshots: call-trace cold manifest gap between %d and %d", to, segs[i].FromTxNum)
		}
		if segs[i].ToTxNum > to {
			to = segs[i].ToTxNum
		}
	}
	return from, to, true, nil
}

// selectCandidateCallTraceSegments narrows segments to [fromBlock, toBlock]
// and consults any matching GTCTRT01 routing shard to skip segments that cannot
// contain addr (or roleFilter).
func (m *Manager) selectCandidateCallTraceSegments(
	manifest *Manifest,
	segs []SegmentRef,
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
) ([]SegmentRef, error) {
	// Check if a single routing shard covers a slice of segs.
	routings := manifest.CallTraceRoutingSegments()
	routedSkip := make([]bool, len(segs))
	if len(routings) > 0 {
		for _, rref := range routings {
			// Find contiguous segment slice covered by this routing shard.
			startIdx := -1
			endIdx := -1
			for i, s := range segs {
				if s.FromTxNum >= rref.FromTxNum && s.ToTxNum <= rref.ToTxNum {
					if startIdx < 0 {
						startIdx = i
					}
					endIdx = i + 1
				}
			}
			if startIdx < 0 || endIdx <= startIdx {
				continue
			}
			slice := segs[startIdx:endIdx]
			rr, release, err := m.openCallTraceRouting(rref)
			if err != nil {
				return nil, err
			}
			matches := rr.MatchesSources(slice)
			if matches {
				entry, found, lerr := rr.Lookup(addr)
				release()
				if lerr != nil {
					return nil, lerr
				}
				if !found || (roleFilter != 0 && entry.AggRoleMask&roleFilter == 0) {
					for i := startIdx; i < endIdx; i++ {
						routedSkip[i] = true
					}
					continue
				}
				for relIdx := 0; relIdx < len(slice); relIdx++ {
					if uint16(relIdx) < entry.FirstSegIdx || uint16(relIdx) > entry.LastSegIdx {
						routedSkip[startIdx+relIdx] = true
						continue
					}
					bucketBit := uint64(1) << uint(relIdx/callTraceRoutingBucketSpan)
					if entry.BucketMask&bucketBit == 0 {
						routedSkip[startIdx+relIdx] = true
					}
				}
			} else {
				release()
			}
		}
	}

	out := make([]SegmentRef, 0, len(segs))
	for i, s := range segs {
		if routedSkip[i] {
			continue
		}
		if s.ToTxNum < fromBlock || s.FromTxNum > toBlock {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

// IterateColdCallTraces streams cold .cti hits for addr across [fromBlock, toBlock]
// in ascending (!desc) or descending (desc) global txNum order.
func (m *Manager) IterateColdCallTraces(
	ctx context.Context,
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) error {
	if m == nil || toBlock < fromBlock {
		return nil
	}
	if !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return err
	}
	segs := manifest.CallTraceIndexSegments()
	if len(segs) == 0 {
		return nil
	}
	candidates, err := m.selectCandidateCallTraceSegments(manifest, segs, addr, fromBlock, toBlock, roleFilter)
	if err != nil {
		return err
	}
	precompileBit := common.PrecompileBitMaskFromAccountID(addr)

	visit := func(ref SegmentRef) (bool, error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		seg, release, err := m.openCallTraceSegment(ref)
		if err != nil {
			return false, err
		}
		defer release()
		// Fast O(1) header precompile presence filter ONLY when the caller
		// exclusively requires precompile invocations (never skip when non-
		// precompile roles like CallTraceRoleTo are also acceptable, e.g. a
		// regular TRX transfer whose destination happens to be address(0x02)).
		const nonPrecompileRoles = rawdb.CallTraceRoleFrom | rawdb.CallTraceRoleTo | rawdb.CallTraceRoleInternal | rawdb.CallTraceRoleCreate
		if precompileBit != 0 && roleFilter&rawdb.CallTraceRolePrecompile != 0 && roleFilter&nonPrecompileRoles == 0 {
			if seg.PrecompilePresenceMask()&precompileBit == 0 {
				return true, nil
			}
		}
		return seg.IterateAddress(ctx, addr, fromBlock, toBlock, roleFilter, desc, cursorTxNum, useCursor, fn)
	}

	if !desc {
		for _, ref := range candidates {
			cont, err := visit(ref)
			if err != nil || !cont {
				return err
			}
		}
		return nil
	}
	for i := len(candidates) - 1; i >= 0; i-- {
		cont, err := visit(candidates[i])
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

// FindColdContractCreation locates the first committed creation hit
// (CallTraceRoleCreate) for addr in cold .cti/.ctr storage in O(1) routed I/O.
func (m *Manager) FindColdContractCreation(ctx context.Context, addr common.AccountID) (rawdb.CallTraceHit, bool, error) {
	if m == nil {
		return rawdb.CallTraceHit{}, false, nil
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return rawdb.CallTraceHit{}, false, err
	}
	segs := manifest.CallTraceIndexSegments()
	if len(segs) == 0 {
		return rawdb.CallTraceHit{}, false, nil
	}
	fromBlock := segs[0].FromTxNum
	toBlock := segs[len(segs)-1].ToTxNum
	var foundHit rawdb.CallTraceHit
	found := false
	err = m.IterateColdCallTraces(ctx, addr, fromBlock, toBlock, rawdb.CallTraceRoleCreate, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		foundHit = h
		found = true
		return false, nil
	})
	return foundHit, found, err
}

// ManifestCallTraceRoutingUpToDate reports whether manifest currently carries
// a single active GTCTRT01 (.ctr) shard whose authenticated source list matches
// all active cold .cti segments in manifest.
func ManifestCallTraceRoutingUpToDate(dir string, manifest *Manifest) bool {
	if manifest == nil {
		return false
	}
	segs := manifest.CallTraceIndexSegments()
	if len(segs) == 0 {
		return true
	}
	if len(segs) > callTraceRoutingMaxSources {
		return true
	}
	routings := manifest.CallTraceRoutingSegments()
	if len(routings) != 1 {
		return false
	}
	r, err := OpenCallTraceRouting(dir, routings[0])
	if err != nil {
		return false
	}
	defer r.Close()
	return r.MatchesSources(segs)
}

// PublishCallTraceSegments atomically verifies, fsyncs, and merges new .cti
// segments (and optional .ctr routing shards) into manifest.json, retiring any
// replaced overlapping segments of the same kind (and any stale .ctr routing
// shards whose covered .cti sources were retired without a replacement shard).
func PublishCallTraceSegments(dir string, newIndexRefs, newRoutingRefs []SegmentRef) (*Manifest, error) {
	if len(newIndexRefs) == 0 && len(newRoutingRefs) == 0 {
		return nil, errors.New("snapshots: no call-trace segments to publish")
	}
	incomingAll := make([]SegmentRef, 0, len(newIndexRefs)+len(newRoutingRefs))
	incomingAll = append(incomingAll, newIndexRefs...)
	incomingAll = append(incomingAll, newRoutingRefs...)

	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, incomingAll, nil)
	if err != nil {
		return nil, fmt.Errorf("snapshots: verify call-trace segments before publish: %w", err)
	}
	canonRoot := guard.canonRoot

	cur, err := loadProductionManifestReadOnly(canonRoot)
	if err != nil {
		return nil, fmt.Errorf("snapshots: load manifest for call-trace publish: %w", err)
	}
	next := *cloneManifest(cur)
	next.Generation++
	next.PublishedUnix = time.Now().Unix()

	overlaps := func(a, b SegmentRef) bool {
		return a.FromTxNum <= b.ToTxNum && b.FromTxNum <= a.ToTxNum
	}

	existingRetired := make(map[SegmentRef]struct{}, len(next.Retired))
	for _, ref := range next.Retired {
		existingRetired[ref] = struct{}{}
	}
	appendRetired := func(ref SegmentRef) {
		if _, dup := existingRetired[ref]; dup {
			return
		}
		existingRetired[ref] = struct{}{}
		next.Retired = append(next.Retired, ref)
	}

	replaceKind := func(kind SegmentKind, incoming []SegmentRef) []SegmentRef {
		if len(incoming) == 0 {
			return nil
		}
		kept := next.Segments[:0]
		var replacedRefs []SegmentRef
		for _, existing := range next.Segments {
			if existing.Kind == kind && existing.normalizedDataset() == SegmentDatasetCallTraces {
				replaced := false
				for _, inc := range incoming {
					if overlaps(existing, inc) {
						replaced = true
						break
					}
				}
				if replaced {
					appendRetired(existing)
					replacedRefs = append(replacedRefs, existing)
					continue
				}
			}
			kept = append(kept, existing)
		}
		next.Segments = append(kept, incoming...)
		return replacedRefs
	}

	retiredIndexes := replaceKind(SegmentCallTraceIndex, newIndexRefs)
	for _, rIdx := range retiredIndexes {
		covered := append([]SegmentRef(nil), newIndexRefs...)
		sort.Slice(covered, func(i, j int) bool {
			if covered[i].FromTxNum != covered[j].FromTxNum {
				return covered[i].FromTxNum < covered[j].FromTxNum
			}
			return covered[i].ToTxNum < covered[j].ToTxNum
		})
		cursor := rIdx.FromTxNum
		fullyCovered := false
		for _, inc := range covered {
			if inc.ToTxNum < cursor {
				continue
			}
			if inc.FromTxNum > cursor {
				break
			}
			if inc.ToTxNum >= rIdx.ToTxNum {
				fullyCovered = true
				break
			}
			cursor = inc.ToTxNum + 1
		}
		if !fullyCovered {
			return nil, fmt.Errorf("snapshots: partial call-trace index publish would retire active segment %q [%d,%d] without full replacement coverage", rIdx.Path, rIdx.FromTxNum, rIdx.ToTxNum)
		}
	}
	replaceKind(SegmentCallTraceRouting, newRoutingRefs)

	// If active .cti segments changed (e.g. power-of-2 compaction during sync)
	// without publishing a fresh .ctr shard in the same transaction, retire any
	// existing .ctr routing shards overlapping the retired .cti segments so
	// stale routing files don't linger in manifest.Segments.
	if len(retiredIndexes) > 0 && len(newRoutingRefs) == 0 {
		kept := next.Segments[:0]
		for _, existing := range next.Segments {
			if existing.Kind == SegmentCallTraceRouting && existing.normalizedDataset() == SegmentDatasetCallTraces {
				stale := false
				for _, rIdx := range retiredIndexes {
					if overlaps(existing, rIdx) {
						stale = true
						break
					}
				}
				if stale {
					appendRetired(existing)
					continue
				}
			}
			kept = append(kept, existing)
		}
		next.Segments = kept
	}

	// Verify resulting call-trace segments are non-overlapping and preserve full
	// coverage over every retired .cti segment.
	ctSegs := next.CallTraceIndexSegments()
	sort.Slice(ctSegs, func(i, j int) bool { return ctSegs[i].FromTxNum < ctSegs[j].FromTxNum })
	for i := 1; i < len(ctSegs); i++ {
		if ctSegs[i].FromTxNum <= ctSegs[i-1].ToTxNum {
			return nil, fmt.Errorf("snapshots: overlapping call-trace segments [%d,%d] and [%d,%d]",
				ctSegs[i-1].FromTxNum, ctSegs[i-1].ToTxNum, ctSegs[i].FromTxNum, ctSegs[i].ToTxNum)
		}
	}
	for _, rIdx := range retiredIndexes {
		if err := verifyRefsCoverSpan(ctSegs, rIdx.FromTxNum, rIdx.ToTxNum, string(SegmentDatasetCallTraces), SegmentCallTraceIndex); err != nil {
			return nil, err
		}
	}

	if err := publishManifestLockedWithGuard(dir, &next, guard); err != nil {
		return nil, err
	}
	return &next, nil
}

// PreflightRewindManifest checks that rewinding canonical head to maxBlock
// will not orphan externalized Ancient V2 receipts (< v2Coverage) or retire
// cold state-history segments covering blocks already pruned from hot history.
func (m *Manager) PreflightRewindManifest(maxBlock, v2Coverage uint64) error {
	return m.PreflightRewindManifestWithTxNum(maxBlock, v2Coverage, 0, false)
}

// PreflightRewindManifestWithTxNum extends PreflightRewindManifest with exact
// txNum boundary checking so a compacted cold StateDomainChange segment that
// straddles maxTxNum is never retired when its lower blocks were already
// hot-pruned from history/.
func (m *Manager) PreflightRewindManifestWithTxNum(maxBlock, v2Coverage, maxTxNum uint64, hasMaxTxNum bool) error {
	return m.preflightRewindManifest(nil, maxBlock, v2Coverage, maxTxNum, hasMaxTxNum)
}

// PreflightRewindManifestWithDB also checks persisted hot prune and journal
// recovery frontiers before the caller commits the rewind.
func (m *Manager) PreflightRewindManifestWithDB(db ethdb.KeyValueReader, maxBlock, maxTxNum, v2Coverage uint64) error {
	return m.preflightRewindManifest(db, maxBlock, v2Coverage, maxTxNum, true)
}

// PreflightRewindManifestProgress checks frozen V2 EventLog bounds and
// manifest.Progress state-history hot-prune watermarks for callers (such as
// BlockChain.preflightColdRewind) that subsequently verify straddling segment
// hot coverage across both ArchiveJournal and Pebble.
func (m *Manager) PreflightRewindManifestProgress(maxBlock, v2Coverage, maxTxNum uint64, hasMaxTxNum bool) error {
	return m.preflightRewindManifestWithMode(nil, maxBlock, v2Coverage, maxTxNum, hasMaxTxNum, false)
}

func (m *Manager) preflightRewindManifest(db ethdb.KeyValueReader, maxBlock, v2Coverage, maxTxNum uint64, hasMaxTxNum bool) error {
	return m.preflightRewindManifestWithMode(db, maxBlock, v2Coverage, maxTxNum, hasMaxTxNum, true)
}

func (m *Manager) preflightRewindManifestWithMode(db ethdb.KeyValueReader, maxBlock, v2Coverage, maxTxNum uint64, hasMaxTxNum, checkStraddlingHot bool) error {
	if m == nil || m.dir == "" {
		return nil
	}
	if !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return err
	}
	if v2Coverage > 0 {
		for _, seg := range manifest.Segments {
			if seg.normalizedDataset() == SegmentDatasetEventLog && seg.Kind == SegmentEventLog {
				if seg.FromTxNum < v2Coverage && seg.ToTxNum > maxBlock {
					return fmt.Errorf("snapshots: cannot rewind to %d because cold EventLog segment [%d,%d] spans frozen V2 coverage %d",
						maxBlock, seg.FromTxNum, seg.ToTxNum, v2Coverage)
				}
			}
		}
	}
	if manifest.Progress != nil {
		hotPruneBlock := manifest.Progress.HotPruneBlockNum
		hotPruneTx := manifest.Progress.HotPruneTxNum
		if hotPruneBlock > maxBlock {
			return fmt.Errorf("snapshots: cannot rewind to %d below hot-pruned state-history block watermark %d",
				maxBlock, hotPruneBlock)
		}
		if hotPruneTx > 0 {
			for _, seg := range manifest.Segments {
				if seg.Kind == SegmentHistory && seg.normalizedDataset() == SegmentDatasetStateDomainChange {
					if !hasMaxTxNum && seg.FromTxNum <= hotPruneTx && hotPruneBlock > 0 {
						return fmt.Errorf("snapshots: cannot rewind to %d without target txNum while hot-pruned cold StateDomainChange segment [%d,%d] is active",
							maxBlock, seg.FromTxNum, seg.ToTxNum)
					}
					if hasMaxTxNum && seg.FromTxNum <= hotPruneTx && seg.ToTxNum > maxTxNum {
						return fmt.Errorf("snapshots: cannot rewind to %d (txNum=%d) because cold StateDomainChange segment [%d,%d] spans hot-pruned history through txNum %d",
							maxBlock, maxTxNum, seg.FromTxNum, seg.ToTxNum, hotPruneTx)
					}
				}
			}
		}
	}
	if !checkStraddlingHot {
		return nil
	}
	for _, seg := range manifest.Segments {
		var stage rawdb.StageID
		switch seg.Kind {
		case SegmentHistory:
			if seg.normalizedDataset() != SegmentDatasetStateDomainChange || !hasMaxTxNum || seg.FromTxNum > maxTxNum || seg.ToTxNum <= maxTxNum {
				continue
			}
			if db == nil {
				if manifest.Progress != nil && manifest.Progress.HotPruneBlockNum > 0 {
					return fmt.Errorf("snapshots: state segment %q spans hot-pruned history", seg.Path)
				}
				continue
			}
			// The journal can be reclaimed even without a Pebble hot-prune stage.
			if tx, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotHotPrune); err != nil {
				return err
			} else if ok && tx >= seg.FromTxNum {
				return fmt.Errorf("snapshots: state segment %q spans hot-pruned history", seg.Path)
			}
			// Require retained hot ranges back to the beginning of the
			// straddling source, including journal-only coldification.
			nextEnd := maxTxNum
			for b := maxBlock; ; b-- {
				row, found, err := rawdb.ReadStateTxRange(db, b)
				if err != nil {
					return err
				}
				if !found || row.EndTxNum != nextEnd {
					return fmt.Errorf("snapshots: state segment %q straddles rewind without hot range at block %d", seg.Path, b)
				}
				if row.BeginTxNum <= seg.FromTxNum {
					break
				}
				if b == 0 {
					return errors.New("snapshots: missing retained state history prefix")
				}
				nextEnd = row.BeginTxNum - 1
			}
			continue
		case SegmentBalanceTrace:
			stage = rawdb.StageSnapshotBalanceTracePrune
		case SegmentChainIndex, SegmentChainFreezer:
			stage = rawdb.StageSnapshotChainLookupPrune
		case SegmentSectionBloom:
			stage = rawdb.StageSnapshotSectionBloomPrune
		case SegmentCallTraceIndex:
			stage = rawdb.StageCallTraceHotPrune
		default:
			continue
		}
		if seg.FromTxNum > maxBlock || seg.ToTxNum <= maxBlock {
			continue
		}
		// The legacy manifest-only API permits an unbound call-trace
		// index when progress explicitly records a wholly unpruned view.
		// Never apply that inference to journal-bound files or a DB-aware
		// preflight, where independent call-trace frontiers are available.
		if db == nil && seg.Kind == SegmentCallTraceIndex && seg.SourceBlockHash == "" &&
			manifest.Progress != nil && manifest.Progress.HotPruneBlockNum == 0 && manifest.Progress.HotPruneTxNum == 0 {
			continue
		}
		unsafe := db == nil || (stage == rawdb.StageSnapshotChainLookupPrune && seg.FromTxNum < v2Coverage)
		if db != nil {
			b, ok, err := rawdb.ReadStageProgress(db, stage)
			if err != nil {
				return err
			}
			unsafe = unsafe || (ok && b >= seg.FromTxNum)
			if stage == rawdb.StageCallTraceHotPrune {
				b, ok, err = rawdb.ReadStageProgress(db, rawdb.StageSnapshotCallTraceBuild)
				if err != nil {
					return err
				}
				unsafe = unsafe || (ok && b >= seg.FromTxNum)
			}
			if !unsafe {
				if err := verifyRetainedHotRows(db, m.dir, manifest, seg, maxBlock); err != nil {
					return fmt.Errorf("snapshots: rewind through %s [%d,%d]: %w", seg.Kind, seg.FromTxNum, seg.ToTxNum, err)
				}
			}
		}
		if unsafe {
			return fmt.Errorf("snapshots: cannot rewind to %d through %s [%d,%d] without retained hot coverage (%s)", maxBlock, seg.Kind, seg.FromTxNum, seg.ToTxNum, stage)
		}
	}
	return nil
}

// RewindManifestAbove retires cold segments extending above maxBlock (and above
// maxTxNum for txNum-indexed datasets) from manifest.json so post-rewind queries
// and maintenance passes never serve or trust pre-rewind fork cold segments.
func (m *Manager) RewindManifestAbove(maxBlock, maxTxNum uint64, hasMaxTxNum bool) error {
	if m == nil || m.dir == "" {
		return nil
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	cur, err := loadProductionManifestReadOnly(m.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	next := *cloneManifest(cur)
	existingRetired := make(map[SegmentRef]struct{}, len(next.Retired))
	for _, ref := range next.Retired {
		existingRetired[ref] = struct{}{}
	}
	appendRetired := func(ref SegmentRef) {
		if _, dup := existingRetired[ref]; dup {
			return
		}
		existingRetired[ref] = struct{}{}
		next.Retired = append(next.Retired, ref)
	}

	isBlockIndexed := func(ref SegmentRef) bool {
		switch ref.normalizedDataset() {
		case SegmentDatasetCallTraces,
			SegmentDatasetBalanceTrace,
			SegmentDatasetSectionBloom,
			SegmentDatasetEventLog,
			SegmentDatasetChainFreezer:
			return true
		default:
			return false
		}
	}

	changed := false
	var kept []SegmentRef
	retiredStateHistory := false
	for _, seg := range next.Segments {
		retire := false
		if isBlockIndexed(seg) {
			if seg.ToTxNum > maxBlock {
				retire = true
			}
		} else if hasMaxTxNum {
			if seg.ToTxNum > maxTxNum {
				retire = true
			}
		} else if next.Progress != nil && next.Progress.HotPruneBlockNum > maxBlock {
			retire = true
		}
		if retire {
			appendRetired(seg)
			changed = true
			if !isBlockIndexed(seg) {
				retiredStateHistory = true
			}
			continue
		}
		kept = append(kept, seg)
	}
	// If any txNum-indexed state history segment was retired, also retire any
	// global/sharded routing or latest segments extending above maxTxNum (or all
	// latest/global-system-routing segments if latest cut > maxTxNum).
	if retiredStateHistory || (hasMaxTxNum && next.LatestStateTxNum > maxTxNum) {
		filtered := kept[:0]
		for _, seg := range kept {
			if (seg.Kind == SegmentLatest || seg.Kind == SegmentBTree || IsLatestAccessorRef(seg)) &&
				(!hasMaxTxNum || seg.ToTxNum > maxTxNum || next.LatestStateTxNum > maxTxNum) {
				appendRetired(seg)
				changed = true
				continue
			}
			if seg.Kind == SegmentSmallSystemHistoryRouting || seg.Kind == SegmentSystemHistoryRouting {
				appendRetired(seg)
				changed = true
				continue
			}
			filtered = append(filtered, seg)
		}
		kept = filtered
		if !hasMaxTxNum || next.LatestStateTxNum > maxTxNum {
			next.LatestStateTxNum = 0
		}
	}
	next.Segments = kept
	if hasMaxTxNum && next.VisibleTxEnd > maxTxNum {
		var maxHistEnd uint64
		var minHistStart uint64
		hasHist := false
		for _, seg := range next.Segments {
			if seg.Kind == SegmentHistory && seg.normalizedDataset() == SegmentDatasetStateDomainChange {
				if !hasHist || seg.FromTxNum < minHistStart {
					minHistStart = seg.FromTxNum
				}
				if seg.ToTxNum > maxHistEnd {
					maxHistEnd = seg.ToTxNum
				}
				hasHist = true
			}
		}
		if hasHist {
			next.VisibleTxStart = minHistStart
			next.VisibleTxEnd = maxHistEnd
		} else {
			next.VisibleTxStart = 0
			next.VisibleTxEnd = 0
		}
		changed = true
	}
	if next.Progress != nil {
		clamped := clampProgressToManifest(next.Progress, &next)
		if clamped != nil {
			if clamped.HotPruneBlockNum > maxBlock {
				clamped.HotPruneBlockNum = maxBlock
				changed = true
			}
			if clamped.StateChangeIndexPruneBlockNum > maxBlock {
				clamped.StateChangeIndexPruneBlockNum = maxBlock
				changed = true
			}
			if hasMaxTxNum && clamped.HotPruneTxNum > maxTxNum {
				clamped.HotPruneTxNum = maxTxNum
				changed = true
			}
		}
		if *clamped != *next.Progress {
			changed = true
		}
		next.Progress = clamped
	}
	if !changed {
		return nil
	}
	next.Generation++
	next.PublishedUnix = time.Now().Unix()
	guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(m.dir, next.Segments, nil)
	if err != nil {
		return err
	}
	err = publishManifestLockedWithGuard(m.dir, &next, guard)
	// A post-rename sync failure can still make the new view visible.
	m.historyResetEpoch.Add(1)
	if err != nil {
		return err
	}
	if cache := m.getColdRangeCache(); cache != nil {
		cache.Reset()
	}
	if _, err := m.currentManifest(); err != nil {
		return err
	}
	return nil
}

// RetireAllStateHistorySegments retires all txNum-indexed state-history,
// routing, and latest segments while preserving block-indexed cold datasets
// (CallTraces, EventLog, Ancient, BalanceTrace). Used when full from-genesis
// replay recaptures clean ArchiveJournal state history from block #1 because
// rolling history expiry had previously trimmed the genesis cold prefix
// (VisibleTxStart > 0), preventing overlapping cold segments from stalling
// HistoryColdWorker.
func (m *Manager) RetireAllStateHistorySegments() error {
	if m == nil || m.dir == "" {
		return nil
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	cur, err := loadProductionManifestReadOnly(m.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	next := *cloneManifest(cur)
	existingRetired := make(map[SegmentRef]struct{}, len(next.Retired))
	for _, ref := range next.Retired {
		existingRetired[ref] = struct{}{}
	}
	appendRetired := func(ref SegmentRef) {
		if _, dup := existingRetired[ref]; dup {
			return
		}
		existingRetired[ref] = struct{}{}
		next.Retired = append(next.Retired, ref)
	}
	isBlockIndexed := func(ref SegmentRef) bool {
		switch ref.normalizedDataset() {
		case SegmentDatasetCallTraces,
			SegmentDatasetBalanceTrace,
			SegmentDatasetSectionBloom,
			SegmentDatasetEventLog,
			SegmentDatasetChainFreezer:
			return true
		default:
			return false
		}
	}

	changed := false
	var kept []SegmentRef
	for _, seg := range next.Segments {
		if isBlockIndexed(seg) {
			kept = append(kept, seg)
			continue
		}
		appendRetired(seg)
		changed = true
	}
	next.Segments = kept
	if next.VisibleTxStart != 0 || next.VisibleTxEnd != 0 || next.LatestStateTxNum != 0 {
		next.VisibleTxStart = 0
		next.VisibleTxEnd = 0
		next.LatestStateTxNum = 0
		changed = true
	}
	if next.Progress != nil {
		clamped := clampProgressToManifest(next.Progress, &next)
		if *clamped != *next.Progress {
			changed = true
		}
		next.Progress = clamped
	}
	if !changed {
		return nil
	}
	next.Generation++
	next.PublishedUnix = time.Now().Unix()
	guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(m.dir, next.Segments, nil)
	if err != nil {
		return err
	}
	err = publishManifestLockedWithGuard(m.dir, &next, guard)
	// A post-rename sync failure can still make the new view visible.
	m.historyResetEpoch.Add(1)
	if err != nil {
		return err
	}
	if cache := m.getColdRangeCache(); cache != nil {
		cache.Reset()
	}
	if _, err := m.currentManifest(); err != nil {
		return err
	}
	return nil
}

// ReclaimRetiredCallTracesResult summarizes one inline reclamation pass of
// obsolete CallTraces (.cti / .ctr) files from manifest.Retired.
type ReclaimRetiredCallTracesResult struct {
	FilesDeleted   int
	FilesMissing   int
	BytesDeleted   uint64
	RetiredTrimmed int
	Deferred       bool
}

// ManifestHasRetiredCallTraces reports whether manifest.Retired contains any
// CallTraces (.cti or .ctr) segment refs awaiting reclamation.
func ManifestHasRetiredCallTraces(manifest *Manifest) bool {
	if manifest == nil {
		return false
	}
	for _, ref := range manifest.Retired {
		if ref.normalizedDataset() == SegmentDatasetCallTraces &&
			(ref.Kind == SegmentCallTraceIndex || ref.Kind == SegmentCallTraceRouting) {
			return true
		}
	}
	return false
}

// ReclaimRetiredCallTraceSegments verifies active CallTraces replacements,
// safely evicts and unlinks obsolete retired .cti/.ctr files under reader-lease
// and published-catalog protection, fsyncs containing directories, and trims
// confirmed-absent CallTraces entries from manifest.Retired.
//
// Unlike global RetiredPrune (which is deferred during bulk sync), this scoped
// reclaimer runs inline after CallTraces power-of-2 compaction so multi-level
// merges (1->2->4->8->16) do not retain 5x obsolete .cti bytes on disk during
// a 0->HEAD archive sync.
func ReclaimRetiredCallTraceSegments(ctx context.Context, dir string) (*ReclaimRetiredCallTracesResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res := &ReclaimRetiredCallTracesResult{}
	if dir == "" {
		return res, nil
	}

	probeRelease, ok := tryHistoryRetirement()
	if !ok {
		res.Deferred = true
		return res, nil
	}
	probeRelease()

	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return res, nil
		}
		return res, err
	}
	rootInfo, rootErr := os.Lstat(canonRoot)
	if rootErr != nil {
		if os.IsNotExist(rootErr) {
			return res, nil
		}
		return res, rootErr
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return res, fmt.Errorf("snapshots: snapshot root %q is not a physical directory", canonRoot)
	}
	if hasPendingSnapshotBuild(canonRoot) {
		res.Deferred = true
		return res, nil
	}

	snapshotManifest, manifestDigest, _, err := readManifestSnapshotStrict(canonRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return res, nil
		}
		if errors.Is(err, errManifestSnapshotChanged) {
			res.Deferred = true
			return res, nil
		}
		return res, err
	}

	activePaths := make(map[string]struct{}, len(snapshotManifest.Segments))
	for _, ref := range snapshotManifest.Segments {
		activePaths[ref.Path] = struct{}{}
	}
	seen := make(map[string]struct{})
	var retiredCT []SegmentRef
	var retiredIndexes []SegmentRef
	for _, ref := range snapshotManifest.Retired {
		if ref.normalizedDataset() != SegmentDatasetCallTraces ||
			(ref.Kind != SegmentCallTraceIndex && ref.Kind != SegmentCallTraceRouting) {
			continue
		}
		if _, isActive := activePaths[ref.Path]; isActive {
			continue
		}
		if _, dup := seen[ref.Path]; dup {
			continue
		}
		seen[ref.Path] = struct{}{}
		retiredCT = append(retiredCT, ref)
		if ref.Kind == SegmentCallTraceIndex {
			retiredIndexes = append(retiredIndexes, ref)
		}
	}
	if len(retiredCT) == 0 {
		return res, nil
	}

	// Fail-closed coverage gate: never delete retired .cti files unless active
	// .cti segments completely cover their block ranges.
	if len(retiredIndexes) > 0 && !TxRangesCoverAll(retiredIndexes, snapshotManifest.CallTraceIndexSegments()) {
		res.Deferred = true
		return res, nil
	}

	// Destructive deletion gate: authenticate overlapping active .cti/.ctr
	// replacements from disk before unlinking any retired file.
	if err := VerifyActiveCallTracesForRetiredContext(ctx, canonRoot, snapshotManifest, retiredCT); err != nil {
		return res, err
	}

	// Phase 1 (outside exclusive locks): build active & published-catalog
	// protection index.
	prot, stale, err := prepareRetirementProtection(canonRoot, retirementPrepareOptions{
		wantPathsByBase: true,
		operation:       "call-trace retired reclaim",
	})
	if err != nil {
		return res, err
	}
	if stale || prot.batchSnap.prodRawDigest != manifestDigest {
		res.Deferred = true
		return res, nil
	}

	// Phase 2: acquire reader retirement gate + manifestPublicationMu, verify
	// durability & protection bindings, evict caches, unlink obsolete files,
	// fsync containing dirs, and trim confirmed-absent entries from manifest.Retired.
	release, ok := tryHistoryRetirement()
	if !ok {
		res.Deferred = true
		return res, nil
	}
	defer release()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	if curCanon, rErr := resolveSnapshotRootStrict(dir); rErr != nil || curCanon != canonRoot {
		res.Deferred = true
		return res, nil
	}
	if curRoot, rErr := os.Lstat(canonRoot); rErr != nil || !curRoot.IsDir() || curRoot.Mode()&os.ModeSymlink != 0 || !os.SameFile(rootInfo, curRoot) {
		res.Deferred = true
		return res, nil
	}
	if hasPendingSnapshotBuild(canonRoot) {
		res.Deferred = true
		return res, nil
	}
	if err := syncSnapshotDir(canonRoot); err != nil {
		return res, err
	}
	if err := syncPublishedSnapshotManifestsDir(canonRoot); err != nil {
		return res, fmt.Errorf("snapshots: sync published manifests before call-trace reclaim: %w", err)
	}
	if valid, needFallback := verifyRetirementProtectionValidLocked(canonRoot, prot); !valid {
		if !needFallback {
			res.Deferred = true
			return res, nil
		}
		fallbackProt, fallbackStale, fallbackErr := prepareRetirementProtection(canonRoot, retirementPrepareOptions{
			wantPathsByBase: true,
			operation:       "call-trace retired reclaim",
		})
		if fallbackErr != nil {
			return res, fallbackErr
		}
		if fallbackStale || fallbackProt.batchSnap.prodRawDigest != manifestDigest {
			res.Deferred = true
			return res, nil
		}
		prot = fallbackProt
	}

	deletedDirs := make(map[string]struct{})
	gonePhysByRel := make(map[string]string, len(retiredCT))

	for _, ref := range retiredCT {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if _, activeNow := prot.liveActive[ref.Path]; activeNow {
			continue
		}
		if _, pub := prot.publishedActive[ref.Path]; pub {
			continue
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
		if pathErr != nil {
			return res, fmt.Errorf("snapshots: validate retired call-trace %q: %w", ref.Path, pathErr)
		}
		if _, activeNow := prot.liveActivePhys[physPath]; activeNow {
			continue
		}
		if _, pub := prot.publishedActivePhys[physPath]; pub {
			continue
		}
		endDelete, canDelete := beginPendingOutputDelete(canonRoot, normRel)
		if !canDelete {
			res.Deferred = true
			continue
		}
		err := func() error {
			defer endDelete()
			finishEvict := beginEvictImmutableReadCachesForPath(canonRoot, normRel)
			defer finishEvict()

			info, statErr := os.Lstat(physPath)
			if os.IsNotExist(statErr) {
				res.FilesMissing++
				gonePhysByRel[ref.Path] = physPath
				return recordMissingTraceParent(deletedDirs, physPath)
			}
			if statErr != nil {
				return statErr
			}
			if !info.Mode().IsRegular() {
				res.Deferred = true
				return nil
			}
			base := protectedManifestBaseKey(normRel)
			if fileInfoMatchesAny(info, prot.liveActiveByBase[base]) ||
				fileInfoMatchesAny(info, prot.publishedActiveByBase[base]) {
				return nil
			}
			if err := os.Remove(physPath); err != nil {
				if os.IsNotExist(err) {
					res.FilesMissing++
					gonePhysByRel[ref.Path] = physPath
					return recordMissingTraceParent(deletedDirs, physPath)
				}
				return fmt.Errorf("snapshots: remove retired call-trace %q: %w", ref.Path, err)
			}
			res.FilesDeleted++
			res.BytesDeleted += uint64(info.Size())
			gonePhysByRel[ref.Path] = physPath
			deletedDirs[filepath.Clean(filepath.Dir(physPath))] = struct{}{}
			return nil
		}()
		if err != nil {
			return res, err
		}
	}

	if len(gonePhysByRel) == 0 {
		return res, nil
	}
	sortedDirs := make([]string, 0, len(deletedDirs))
	for d := range deletedDirs {
		sortedDirs = append(sortedDirs, d)
	}
	sort.Strings(sortedDirs)
	for _, d := range sortedDirs {
		if err := syncSnapshotDir(d); err != nil {
			return res, fmt.Errorf("snapshots: sync call-trace dir %q after reclaim: %w", d, err)
		}
	}

	// Confirm every candidate is durably absent before trimming manifest.Retired.
	confirmedGone := make(map[string]struct{}, len(gonePhysByRel))
	for rel, physPath := range gonePhysByRel {
		if _, statErr := os.Lstat(physPath); os.IsNotExist(statErr) {
			confirmedGone[rel] = struct{}{}
		}
	}
	if len(confirmedGone) == 0 {
		return res, nil
	}

	guard, err := captureManifestRootBindingGuard(dir)
	if err != nil {
		return res, err
	}
	current, err := loadProductionManifestReadOnly(guard.canonRoot)
	if err != nil {
		return res, err
	}
	curActive := make(map[string]struct{}, len(current.Segments))
	for _, ref := range current.Segments {
		curActive[ref.Path] = struct{}{}
	}
	keptRetired := make([]SegmentRef, 0, len(current.Retired))
	trimmed := 0
	for _, ref := range current.Retired {
		if ref.normalizedDataset() == SegmentDatasetCallTraces &&
			(ref.Kind == SegmentCallTraceIndex || ref.Kind == SegmentCallTraceRouting) {
			if _, isActive := curActive[ref.Path]; !isActive {
				if _, gone := confirmedGone[ref.Path]; gone {
					trimmed++
					continue
				}
			}
		}
		keptRetired = append(keptRetired, ref)
	}
	if trimmed == 0 {
		return res, nil
	}
	next := cloneManifest(current)
	next.Generation++
	next.PublishedUnix = time.Now().Unix()
	next.Retired = keptRetired
	if err := publishManifestLockedWithGuard(dir, next, guard); err != nil {
		return res, err
	}
	res.RetiredTrimmed = trimmed
	return res, nil
}

func recordMissingTraceParent(deletedDirs map[string]struct{}, path string) error {
	parent := filepath.Clean(filepath.Dir(path))
	if _, err := os.Stat(parent); err == nil {
		deletedDirs[parent] = struct{}{}
	} else if !os.IsNotExist(err) {
		return err
	}
	return nil
}
