package snapshots

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

const stateTxRangeBoundsCacheMaxEntries = 131072

type stateTxRangeBoundsKey struct {
	path      string
	size      uint64
	checksum  string
	fromTxNum uint64
	toTxNum   uint64
}

func stateTxRangeBoundsKeyFor(ref SegmentRef) stateTxRangeBoundsKey {
	return stateTxRangeBoundsKey{
		path:      ref.Path,
		size:      ref.Size,
		checksum:  ref.Checksum,
		fromTxNum: ref.FromTxNum,
		toTxNum:   ref.ToTxNum,
	}
}

type stateTxRangeSegmentBounds struct {
	firstBlock      uint64
	rowCount        uint64
	firstTx, lastTx uint64
	lastBlock       uint64
	hasBlocks       bool
}

type stateTxRangeBoundsCache struct {
	mu      sync.RWMutex
	entries map[stateTxRangeBoundsKey]stateTxRangeSegmentBounds
	fifo    []stateTxRangeBoundsKey
	next    int
	limit   int
}

func newStateTxRangeBoundsCache(limit int) *stateTxRangeBoundsCache {
	if limit <= 0 {
		limit = stateTxRangeBoundsCacheMaxEntries
	}
	return &stateTxRangeBoundsCache{limit: limit}
}

func (c *stateTxRangeBoundsCache) get(key stateTxRangeBoundsKey) (stateTxRangeSegmentBounds, bool) {
	if c == nil {
		return stateTxRangeSegmentBounds{}, false
	}
	c.mu.RLock()
	v, ok := c.entries[key]
	c.mu.RUnlock()
	return v, ok
}

func (c *stateTxRangeBoundsCache) put(key stateTxRangeBoundsKey, bounds stateTxRangeSegmentBounds) {
	if c == nil || c.limit <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[stateTxRangeBoundsKey]stateTxRangeSegmentBounds)
	}
	if _, exists := c.entries[key]; exists {
		c.entries[key] = bounds
		return
	}
	if len(c.fifo) < c.limit {
		c.fifo = append(c.fifo, key)
	} else {
		delete(c.entries, c.fifo[c.next])
		c.fifo[c.next] = key
		c.next = (c.next + 1) % c.limit
	}
	c.entries[key] = bounds
}

func (c *stateTxRangeBoundsCache) pruneToManifest(manifest *Manifest) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) == 0 {
		return
	}
	if manifest == nil {
		c.entries = nil
		c.fifo = nil
		c.next = 0
		return
	}
	active := make(map[stateTxRangeBoundsKey]struct{}, len(c.entries))
	for _, ref := range manifest.Segments {
		if ref.Dataset == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			key := stateTxRangeBoundsKeyFor(ref)
			if _, cached := c.entries[key]; cached {
				active[key] = struct{}{}
			}
		}
	}
	if len(active) == len(c.entries) {
		return
	}
	if len(active) == 0 {
		c.entries = nil
		c.fifo = nil
		c.next = 0
		return
	}
	nextEntries := make(map[stateTxRangeBoundsKey]stateTxRangeSegmentBounds, len(active))
	nextFIFO := make([]stateTxRangeBoundsKey, 0, len(active))
	for _, key := range c.fifo {
		if _, keep := active[key]; !keep {
			continue
		}
		if _, dup := nextEntries[key]; dup {
			continue
		}
		nextEntries[key] = c.entries[key]
		nextFIFO = append(nextFIFO, key)
	}
	c.entries = nextEntries
	c.fifo = nextFIFO
	c.next = 0
}

func (m *Manager) getTxRangeBoundsCache() *stateTxRangeBoundsCache {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	c := m.txRangeBoundsCache
	m.mu.RUnlock()
	if c != nil {
		return c
	}
	m.mu.Lock()
	if m.txRangeBoundsCache == nil {
		m.txRangeBoundsCache = newStateTxRangeBoundsCache(stateTxRangeBoundsCacheMaxEntries)
	}
	c = m.txRangeBoundsCache
	m.mu.Unlock()
	return c
}

func (m *Manager) notifyTxRangeSegmentProbe(ref SegmentRef) {
	if m == nil {
		return
	}
	m.mu.RLock()
	hook := m.onTxRangeSegmentProbe
	m.mu.RUnlock()
	if hook != nil {
		hook(ref)
	}
}

func visibleTxRangeHistoryRows(manifest *Manifest) ([]uint32, bool) {
	if manifest == nil {
		return nil, true
	}
	if rows, disjoint, ok := manifestTxRangeHistoryRows(manifest); ok {
		return rows, disjoint
	}
	var rows []uint32
	for i, ref := range manifest.Segments {
		if ref.Dataset == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory &&
			ref.ToTxNum >= manifest.VisibleTxStart && ref.FromTxNum <= manifest.VisibleTxEnd {
			rows = append(rows, uint32(i))
		}
	}
	slices.SortFunc(rows, func(a, b uint32) int {
		left, right := manifest.Segments[a], manifest.Segments[b]
		if left.FromTxNum < right.FromTxNum {
			return -1
		}
		if left.FromTxNum > right.FromTxNum {
			return 1
		}
		if left.ToTxNum < right.ToTxNum {
			return -1
		}
		if left.ToTxNum > right.ToTxNum {
			return 1
		}
		return int(a) - int(b)
	})
	disjoint := true
	for i, row := range rows {
		ref := manifest.Segments[row]
		if ref.ToTxNum < ref.FromTxNum {
			disjoint = false
			break
		}
		if i > 0 && ref.FromTxNum <= manifest.Segments[rows[i-1]].ToTxNum {
			disjoint = false
			break
		}
	}
	return rows, disjoint
}

func stateTxRangeVisibleInSegment(manifest *Manifest, ref SegmentRef, row *rawdb.StateTxRange) bool {
	if manifest == nil || row == nil {
		return false
	}
	if row.BeginTxNum < manifest.VisibleTxStart || row.EndTxNum > manifest.VisibleTxEnd {
		return false
	}
	if row.BeginTxNum < ref.FromTxNum || row.EndTxNum > ref.ToTxNum {
		return false
	}
	return true
}

// A tx-sliced block is visible only if every piece carries the identical
// block identity and full range. The common whole-block path does no extra IO.
func visibleBlockRange(ctx context.Context, dir string, manifest *Manifest, registry DomainRegistry, ref SegmentRef, row *rawdb.StateTxRange) (bool, error) {
	if stateTxRangeVisibleInSegment(manifest, ref, row) {
		return true, nil
	}
	if row == nil || row.BeginTxNum < manifest.VisibleTxStart || row.EndTxNum > manifest.VisibleTxEnd {
		return false, nil
	}
	rows, disjoint := visibleTxRangeHistoryRows(manifest)
	if !disjoint {
		return false, nil
	}
	next := row.BeginTxNum
	for _, idx := range rows {
		part := manifest.Segments[idx]
		if part.ToTxNum < next {
			continue
		}
		if part.FromTxNum > next {
			break
		}
		if part != ref {
			other, found, err := readStateTxRangeInSegmentContext(ctx, dir, manifest, registry, part, row.BlockNum)
			if err != nil || !found {
				return false, err
			}
			if *other != *row {
				return false, fmt.Errorf("snapshots: inconsistent split tx range at block %d", row.BlockNum)
			}
		}
		if part.ToTxNum >= row.EndTxNum {
			return true, nil
		}
		next = part.ToTxNum + 1
	}
	return false, nil
}

func (m *Manager) stateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, false, err
	}
	return stateTxRangeForBlockSearchContext(ctx, m.dir, manifest, m.getTxRangeBoundsCache(), m.notifyTxRangeSegmentProbe, blockNum)
}

func stateTxRangeForBlockInManifest(ctx context.Context, dir string, manifest *Manifest, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if manifest == nil {
		return nil, false, nil
	}
	return stateTxRangeForBlockSearchContext(ctx, dir, manifest, nil, nil, blockNum)
}

func stateTxRangeForBlockSearchContext(ctx context.Context, dir string, manifest *Manifest, boundsCache *stateTxRangeBoundsCache, onProbe func(SegmentRef), blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	rows, disjoint := visibleTxRangeHistoryRows(manifest)
	if len(rows) == 0 {
		return nil, false, nil
	}
	if !disjoint {
		return stateTxRangeForBlockLinearContext(ctx, dir, manifest, onProbe, blockNum)
	}
	registry := DefaultDomainRegistry()

	probeAt := func(idx int) (stateTxRangeSegmentBounds, *rawdb.StateTxRange, bool, error) {
		if err := ctx.Err(); err != nil {
			return stateTxRangeSegmentBounds{}, nil, false, err
		}
		ref := manifest.Segments[rows[idx]]
		key := stateTxRangeBoundsKeyFor(ref)
		if bounds, ok := boundsCache.get(key); ok {
			return bounds, nil, false, nil
		}
		if onProbe != nil {
			onProbe(ref)
		}
		bounds, row, err := probeStateTxRangeSegmentContext(ctx, dir, manifest, registry, ref, blockNum)
		if err != nil {
			return stateTxRangeSegmentBounds{}, nil, false, err
		}
		boundsCache.put(key, bounds)
		return bounds, row, true, nil
	}

	lo, hi := 0, len(rows)-1
	for lo <= hi {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		mid := lo + (hi-lo)/2
		probeIdx := mid
		bounds, row, resolved, err := probeAt(probeIdx)
		if err != nil {
			return nil, false, err
		}
		if !bounds.hasBlocks {
			foundNonEmpty := false
			for offset := 1; mid-offset >= lo || mid+offset <= hi; offset++ {
				if right := mid + offset; right <= hi {
					b, r, res, err := probeAt(right)
					if err != nil {
						return nil, false, err
					}
					if b.hasBlocks {
						probeIdx, bounds, row, resolved = right, b, r, res
						foundNonEmpty = true
						break
					}
				}
				if left := mid - offset; left >= lo {
					b, r, res, err := probeAt(left)
					if err != nil {
						return nil, false, err
					}
					if b.hasBlocks {
						probeIdx, bounds, row, resolved = left, b, r, res
						foundNonEmpty = true
						break
					}
				}
			}
			if !foundNonEmpty {
				return nil, false, nil
			}
		}
		if blockNum < bounds.firstBlock {
			if probeIdx >= mid {
				hi = mid - 1
			} else {
				hi = probeIdx - 1
			}
			continue
		}
		if blockNum > bounds.lastBlock {
			if probeIdx <= mid {
				lo = mid + 1
			} else {
				lo = probeIdx + 1
			}
			continue
		}
		ref := manifest.Segments[rows[probeIdx]]
		if !resolved {
			if onProbe != nil {
				onProbe(ref)
			}
			var found bool
			row, found, err = readStateTxRangeInSegmentContext(ctx, dir, manifest, registry, ref, blockNum)
			if err != nil {
				return nil, false, err
			}
			if !found {
				row = nil
			}
		}
		if visible, err := visibleBlockRange(ctx, dir, manifest, registry, ref, row); err != nil {
			return nil, false, err
		} else if visible {
			return row, true, nil
		}
		// Handle degenerate boundary-split segments (synthetic tests only)
		// without broadening normal lookups.
		if blockNum == bounds.firstBlock && probeIdx > 0 {
			neighbor := manifest.Segments[rows[probeIdx-1]]
			if onProbe != nil {
				onProbe(neighbor)
			}
			nrow, found, err := readStateTxRangeInSegmentContext(ctx, dir, manifest, registry, neighbor, blockNum)
			if err != nil {
				return nil, false, err
			}
			if found && stateTxRangeVisibleInSegment(manifest, neighbor, nrow) {
				return nrow, true, nil
			}
		}
		if blockNum == bounds.lastBlock && probeIdx+1 < len(rows) {
			neighbor := manifest.Segments[rows[probeIdx+1]]
			if onProbe != nil {
				onProbe(neighbor)
			}
			nrow, found, err := readStateTxRangeInSegmentContext(ctx, dir, manifest, registry, neighbor, blockNum)
			if err != nil {
				return nil, false, err
			}
			if found && stateTxRangeVisibleInSegment(manifest, neighbor, nrow) {
				return nrow, true, nil
			}
		}
		return nil, false, nil
	}
	return nil, false, nil
}

func stateTxRangeForBlockLinearContext(ctx context.Context, dir string, manifest *Manifest, onProbe func(SegmentRef), blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	var derived *rawdb.StateTxRange
	registry := DefaultDomainRegistry()
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
			continue
		}
		if onProbe != nil {
			onProbe(ref)
		}
		cfg, ok := registry.ConfigForRef(ref)
		if ok && cfg.IsHistoryBinarySegmentPath(ref.Path) {
			idxRef, hasIdx := cfg.HistoryIndexRef(manifest, ref)
			if !hasIdx {
				accRef, hasAcc := cfg.HistoryAccessorRef(manifest, ref)
				if !hasAcc || !accRef.SelfIndexed {
					return nil, false, fmt.Errorf("snapshots: binary state-domain-change history %q missing required index %q", ref.Path, cfg.HistoryIndexPathFor(ref.Path))
				}
			}
			row, ok, err := readStateDomainChangeBinaryTxRangeForBlockByIndexFileContext(ctx, dir, ref, idxRef, blockNum)
			if err != nil {
				return nil, false, err
			}
			if !ok || !stateTxRangeVisibleInSegment(manifest, ref, row) {
				continue
			}
			return row, true, nil
		}
		seg, err := OpenStateDomainChangeSegment(dir, ref)
		if err != nil {
			return nil, false, err
		}
		for _, row := range seg.TxRanges {
			if row == nil || row.BlockNum != blockNum {
				continue
			}
			if visible, err := visibleBlockRange(ctx, dir, manifest, registry, ref, row); err != nil {
				return nil, false, err
			} else if !visible {
				return nil, false, nil
			}
			return cloneStateTxRangeForSegment(row), true, nil
		}
		if derived == nil {
			derived = stateTxRangeForBlockFromChanges(blockNum, ref, seg.Changes)
		}
	}
	if derived != nil && derived.BeginTxNum >= manifest.VisibleTxStart && derived.EndTxNum <= manifest.VisibleTxEnd {
		return derived, true, nil
	}
	return nil, false, nil
}

func probeStateTxRangeSegmentContext(ctx context.Context, dir string, manifest *Manifest, registry DomainRegistry, ref SegmentRef, blockNum uint64) (stateTxRangeSegmentBounds, *rawdb.StateTxRange, error) {
	cfg, ok := registry.ConfigForRef(ref)
	if ok && cfg.IsHistoryBinarySegmentPath(ref.Path) {
		idxRef, hasIdx := cfg.HistoryIndexRef(manifest, ref)
		if !hasIdx {
			accRef, hasAcc := cfg.HistoryAccessorRef(manifest, ref)
			if !hasAcc || !accRef.SelfIndexed {
				return stateTxRangeSegmentBounds{}, nil, fmt.Errorf("snapshots: binary state-domain-change history %q missing required index %q", ref.Path, cfg.HistoryIndexPathFor(ref.Path))
			}
		}
		bounds, row, found, err := probeStateDomainChangeBinaryTxRangeForBlockContext(ctx, dir, ref, idxRef, blockNum)
		if err != nil {
			return stateTxRangeSegmentBounds{}, nil, err
		}
		if !found {
			row = nil
		}
		return bounds, row, nil
	}
	seg, err := OpenStateDomainChangeSegment(dir, ref)
	if err != nil {
		return stateTxRangeSegmentBounds{}, nil, err
	}
	bounds, row := probeJSONStateDomainChangeSegmentTxRange(manifest, ref, seg, blockNum)
	return bounds, row, nil
}

func readStateTxRangeInSegmentContext(ctx context.Context, dir string, manifest *Manifest, registry DomainRegistry, ref SegmentRef, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	cfg, ok := registry.ConfigForRef(ref)
	if ok && cfg.IsHistoryBinarySegmentPath(ref.Path) {
		idxRef, hasIdx := cfg.HistoryIndexRef(manifest, ref)
		if !hasIdx {
			accRef, hasAcc := cfg.HistoryAccessorRef(manifest, ref)
			if !hasAcc || !accRef.SelfIndexed {
				return nil, false, fmt.Errorf("snapshots: binary state-domain-change history %q missing required index %q", ref.Path, cfg.HistoryIndexPathFor(ref.Path))
			}
		}
		return readStateDomainChangeBinaryTxRangeForBlockByIndexFileContext(ctx, dir, ref, idxRef, blockNum)
	}
	seg, err := OpenStateDomainChangeSegment(dir, ref)
	if err != nil {
		return nil, false, err
	}
	_, row := probeJSONStateDomainChangeSegmentTxRange(manifest, ref, seg, blockNum)
	return row, row != nil, nil
}

func probeJSONStateDomainChangeSegmentTxRange(manifest *Manifest, ref SegmentRef, seg *StateDomainChangeSegment, blockNum uint64) (stateTxRangeSegmentBounds, *rawdb.StateTxRange) {
	var bounds stateTxRangeSegmentBounds
	var matched *rawdb.StateTxRange
	for _, row := range seg.TxRanges {
		if row == nil {
			continue
		}
		if !bounds.hasBlocks {
			bounds.firstBlock, bounds.lastBlock, bounds.hasBlocks = row.BlockNum, row.BlockNum, true
		} else {
			if row.BlockNum < bounds.firstBlock {
				bounds.firstBlock = row.BlockNum
			}
			if row.BlockNum > bounds.lastBlock {
				bounds.lastBlock = row.BlockNum
			}
		}
		bounds.rowCount++
		if bounds.rowCount == 1 {
			bounds.firstTx = row.BeginTxNum
		}
		bounds.lastTx = row.EndTxNum
		if matched == nil && row.BlockNum == blockNum {
			matched = cloneStateTxRangeForSegment(row)
		}
	}
	for _, change := range seg.Changes {
		if change == nil {
			continue
		}
		if !bounds.hasBlocks {
			bounds.firstBlock, bounds.lastBlock, bounds.hasBlocks = change.BlockNum, change.BlockNum, true
		} else {
			if change.BlockNum < bounds.firstBlock {
				bounds.firstBlock = change.BlockNum
			}
			if change.BlockNum > bounds.lastBlock {
				bounds.lastBlock = change.BlockNum
			}
		}
	}
	if matched == nil && bounds.hasBlocks && blockNum >= bounds.firstBlock && blockNum <= bounds.lastBlock {
		if derived := stateTxRangeForBlockFromChanges(blockNum, ref, seg.Changes); stateTxRangeVisibleInSegment(manifest, ref, derived) {
			matched = derived
		}
	}
	return bounds, matched
}

// IterateStateTxRangesByBlockRangeContext streams cold StateTxRange rows for
// blocks in the inclusive range [fromBlock, toBlock] in ascending block order.
// It uses O(log S) segment binary search to locate the first intersecting
// segment and opens only segments overlapping [fromBlock, toBlock].
func (m *Manager) IterateStateTxRangesByBlockRangeContext(ctx context.Context, fromBlock, toBlock uint64, fn func(*rawdb.StateTxRange) (bool, error)) error {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: inverted state tx block range [%d,%d]", fromBlock, toBlock)
	}
	if fn == nil {
		return nil
	}
	var lastBlock uint64
	var emitted bool
	visit := func(row *rawdb.StateTxRange) (bool, error) {
		if emitted && row.BlockNum == lastBlock {
			return true, nil
		}
		lastBlock, emitted = row.BlockNum, true
		return fn(row)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return err
	}
	rows, disjoint := visibleTxRangeHistoryRows(manifest)
	if len(rows) == 0 {
		return nil
	}
	registry := DefaultDomainRegistry()
	boundsCache := m.getTxRangeBoundsCache()

	startIdx := 0
	if disjoint {
		// Binary search for the first non-empty segment with lastBlock >= fromBlock.
		lo, hi := 0, len(rows)
		for lo < hi {
			if err := ctx.Err(); err != nil {
				return err
			}
			mid := lo + (hi-lo)/2
			probeIdx := mid
			bounds, err := m.segmentTxRangeBoundsContext(ctx, manifest, registry, boundsCache, manifest.Segments[rows[probeIdx]])
			if err != nil {
				return err
			}
			if !bounds.hasBlocks {
				found := false
				for right := mid + 1; right < hi; right++ {
					b, err := m.segmentTxRangeBoundsContext(ctx, manifest, registry, boundsCache, manifest.Segments[rows[right]])
					if err != nil {
						return err
					}
					if b.hasBlocks {
						probeIdx, bounds = right, b
						found = true
						break
					}
				}
				if !found {
					hi = mid
					continue
				}
			}
			if bounds.lastBlock < fromBlock {
				lo = probeIdx + 1
			} else {
				hi = mid
			}
		}
		startIdx = lo
	}

	for i := startIdx; i < len(rows); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref := manifest.Segments[rows[i]]
		key := stateTxRangeBoundsKeyFor(ref)
		if cached, ok := boundsCache.get(key); ok {
			if !cached.hasBlocks || cached.lastBlock < fromBlock {
				continue
			}
			if cached.firstBlock > toBlock {
				if disjoint {
					break
				}
				continue
			}
		}
		m.notifyTxRangeSegmentProbe(ref)
		bounds, cont, err := iterateStateTxRangesInSegmentByBlockRangeContext(ctx, m.dir, manifest, registry, ref, fromBlock, toBlock, visit)
		if err != nil {
			return err
		}
		boundsCache.put(key, bounds)
		if !cont {
			return nil
		}
		if disjoint && bounds.hasBlocks && bounds.lastBlock >= toBlock {
			break
		}
	}
	return ctx.Err()
}

// IterateStateTxRangesByBlockAndTxRangeContext streams visible cold StateTxRange
// rows for blocks in [fromBlock, toBlock] whose transaction bounds can fall
// within [fromTxNum, toTxNum]. Narrowing candidate segments by manifest
// [FromTxNum, ToTxNum] avoids probing unrelated segments on disk.
func (m *Manager) IterateStateTxRangesByBlockAndTxRangeContext(ctx context.Context, fromBlock, toBlock, fromTxNum, toTxNum uint64, fn func(*rawdb.StateTxRange) (bool, error)) error {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: inverted state tx block range [%d,%d]", fromBlock, toBlock)
	}
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: inverted state tx range [%d,%d]", fromTxNum, toTxNum)
	}
	if fn == nil {
		return nil
	}
	var lastBlock uint64
	var emitted bool
	visit := func(row *rawdb.StateTxRange) (bool, error) {
		if row.EndTxNum < fromTxNum || row.BeginTxNum > toTxNum {
			return true, nil
		}
		if emitted && row.BlockNum == lastBlock {
			return true, nil
		}
		lastBlock, emitted = row.BlockNum, true
		return fn(row)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return err
	}
	rows, disjoint := visibleTxRangeHistoryRows(manifest)
	if len(rows) == 0 {
		return nil
	}
	registry := DefaultDomainRegistry()
	boundsCache := m.getTxRangeBoundsCache()

	startIdx := 0
	if disjoint {
		startIdx = sort.Search(len(rows), func(i int) bool {
			return manifest.Segments[rows[i]].ToTxNum >= fromTxNum
		})
	}

	for i := startIdx; i < len(rows); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref := manifest.Segments[rows[i]]
		if ref.ToTxNum < fromTxNum {
			continue
		}
		if ref.FromTxNum > toTxNum {
			break
		}
		key := stateTxRangeBoundsKeyFor(ref)
		if cached, ok := boundsCache.get(key); ok {
			if !cached.hasBlocks || cached.lastBlock < fromBlock {
				continue
			}
			if cached.firstBlock > toBlock {
				if disjoint {
					break
				}
				continue
			}
		}
		m.notifyTxRangeSegmentProbe(ref)
		bounds, cont, err := iterateStateTxRangesInSegmentByBlockRangeContext(ctx, m.dir, manifest, registry, ref, fromBlock, toBlock, visit)
		if err != nil {
			return err
		}
		boundsCache.put(key, bounds)
		if !cont {
			return nil
		}
		if disjoint && bounds.hasBlocks && bounds.lastBlock >= toBlock {
			break
		}
	}
	return ctx.Err()
}

func (m *Manager) segmentTxRangeBoundsContext(ctx context.Context, manifest *Manifest, registry DomainRegistry, boundsCache *stateTxRangeBoundsCache, ref SegmentRef) (stateTxRangeSegmentBounds, error) {
	key := stateTxRangeBoundsKeyFor(ref)
	if bounds, ok := boundsCache.get(key); ok {
		return bounds, nil
	}
	m.notifyTxRangeSegmentProbe(ref)
	bounds, _, err := probeStateTxRangeSegmentContext(ctx, m.dir, manifest, registry, ref, 0)
	if err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	boundsCache.put(key, bounds)
	return bounds, nil
}

func iterateStateTxRangesInSegmentByBlockRangeContext(ctx context.Context, dir string, manifest *Manifest, registry DomainRegistry, ref SegmentRef, fromBlock, toBlock uint64, fn func(*rawdb.StateTxRange) (bool, error)) (stateTxRangeSegmentBounds, bool, error) {
	visit := func(row *rawdb.StateTxRange) (bool, error) {
		if visible, err := visibleBlockRange(ctx, dir, manifest, registry, ref, row); err != nil {
			return false, err
		} else if !visible {
			return true, nil
		}
		return fn(row)
	}
	cfg, ok := registry.ConfigForRef(ref)
	if ok && cfg.IsHistoryBinarySegmentPath(ref.Path) {
		idxRef, hasIdx := cfg.HistoryIndexRef(manifest, ref)
		if !hasIdx {
			accRef, hasAcc := cfg.HistoryAccessorRef(manifest, ref)
			if !hasAcc || !accRef.SelfIndexed {
				return stateTxRangeSegmentBounds{}, false, fmt.Errorf("snapshots: binary state-domain-change history %q missing required index %q", ref.Path, cfg.HistoryIndexPathFor(ref.Path))
			}
		}
		return iterateStateDomainChangeBinaryTxRangesByBlockRangeContext(ctx, dir, ref, idxRef, fromBlock, toBlock, visit)
	}
	seg, err := OpenStateDomainChangeSegment(dir, ref)
	if err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	bounds, _ := probeJSONStateDomainChangeSegmentTxRange(manifest, ref, seg, 0)
	if !bounds.hasBlocks || toBlock < bounds.firstBlock || fromBlock > bounds.lastBlock {
		return bounds, true, nil
	}
	rows := make([]*rawdb.StateTxRange, 0, len(seg.TxRanges))
	seen := make(map[uint64]struct{}, len(seg.TxRanges))
	for _, row := range seg.TxRanges {
		if row == nil || row.BlockNum < fromBlock || row.BlockNum > toBlock {
			continue
		}
		if !stateTxRangeVisibleInSegment(manifest, ref, row) {
			continue
		}
		rows = append(rows, cloneStateTxRangeForSegment(row))
		seen[row.BlockNum] = struct{}{}
	}
	if len(rows) == 0 && len(seg.Changes) > 0 {
		derived := make(map[uint64]*rawdb.StateTxRange)
		for _, change := range seg.Changes {
			if change == nil || change.BlockNum < fromBlock || change.BlockNum > toBlock {
				continue
			}
			if change.TxNum < ref.FromTxNum || change.TxNum > ref.ToTxNum {
				continue
			}
			if _, ok := seen[change.BlockNum]; ok {
				continue
			}
			if err := mergeStateTxRangeFromChange(derived, change); err != nil {
				return bounds, false, err
			}
		}
		for _, row := range derived {
			if stateTxRangeVisibleInSegment(manifest, ref, row) {
				rows = append(rows, row)
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].BlockNum < rows[j].BlockNum })
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return bounds, false, err
		}
		cont, err := fn(row)
		if err != nil || !cont {
			return bounds, cont, err
		}
	}
	return bounds, true, nil
}

// StateTxRangeForTxNumContext returns the visible block containing txNum.
func (m *Manager) StateTxRangeForTxNumContext(ctx context.Context, txNum uint64) (*rawdb.StateTxRange, bool, error) {
	if m == nil {
		return nil, false, nil
	}
	if !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, false, err
	}
	return stateTxRangeForTxNumInManifest(ctx, m.dir, manifest, txNum)
}

// stateTxRangeForTxNumInManifest locates the StateTxRange containing txNum in
// O(log S) RAM binary search over manifest segment [FromTxNum, ToTxNum] bounds
// and one segment open for a whole block. Split ranges verify adjacent pieces.
func stateTxRangeForTxNumInManifest(ctx context.Context, dir string, manifest *Manifest, txNum uint64) (*rawdb.StateTxRange, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if manifest == nil || txNum < manifest.VisibleTxStart || txNum > manifest.VisibleTxEnd {
		return nil, false, nil
	}
	rows, disjoint := visibleTxRangeHistoryRows(manifest)
	if len(rows) == 0 {
		return nil, false, nil
	}
	registry := DefaultDomainRegistry()
	readRef := func(ref SegmentRef) (*rawdb.StateTxRange, bool, error) {
		cfg, ok := registry.ConfigForRef(ref)
		if ok && cfg.IsHistoryBinarySegmentPath(ref.Path) {
			idxRef, hasIdx := cfg.HistoryIndexRef(manifest, ref)
			if !hasIdx {
				accRef, hasAcc := cfg.HistoryAccessorRef(manifest, ref)
				if !hasAcc || !accRef.SelfIndexed {
					return nil, false, fmt.Errorf("snapshots: binary state-domain-change history %q missing required index %q", ref.Path, cfg.HistoryIndexPathFor(ref.Path))
				}
			}
			row, found, err := readStateDomainChangeBinaryTxRangeForTxNumByIndexFileContext(ctx, dir, ref, idxRef, txNum)
			if err != nil || !found {
				return nil, false, err
			}
			if visible, err := visibleBlockRange(ctx, dir, manifest, registry, ref, row); err != nil {
				return nil, false, err
			} else if !visible {
				return nil, false, nil
			}
			return row, true, nil
		}
		seg, err := OpenStateDomainChangeSegment(dir, ref)
		if err != nil {
			return nil, false, err
		}
		for _, row := range seg.TxRanges {
			if row == nil || txNum < row.BeginTxNum || txNum > row.EndTxNum {
				continue
			}
			if visible, err := visibleBlockRange(ctx, dir, manifest, registry, ref, row); err != nil {
				return nil, false, err
			} else if !visible {
				return nil, false, nil
			}
			return cloneStateTxRangeForSegment(row), true, nil
		}
		derived := make(map[uint64]*rawdb.StateTxRange)
		for _, change := range seg.Changes {
			if change == nil || change.TxNum < ref.FromTxNum || change.TxNum > ref.ToTxNum {
				continue
			}
			if err := mergeStateTxRangeFromChange(derived, change); err != nil {
				return nil, false, err
			}
		}
		for _, row := range derived {
			if txNum >= row.BeginTxNum && txNum <= row.EndTxNum && stateTxRangeVisibleInSegment(manifest, ref, row) {
				return row, true, nil
			}
		}
		return nil, false, nil
	}

	if disjoint {
		idx := sort.Search(len(rows), func(i int) bool {
			return manifest.Segments[rows[i]].ToTxNum >= txNum
		})
		if idx >= len(rows) {
			return nil, false, nil
		}
		ref := manifest.Segments[rows[idx]]
		if txNum < ref.FromTxNum || txNum > ref.ToTxNum {
			return nil, false, nil
		}
		return readRef(ref)
	}
	for _, rowIdx := range rows {
		ref := manifest.Segments[rowIdx]
		if txNum < ref.FromTxNum || txNum > ref.ToTxNum {
			continue
		}
		row, ok, err := readRef(ref)
		if err != nil || ok {
			return row, ok, err
		}
	}
	return nil, false, nil
}

// StateHistoryColdBlockSpan describes one active cold StateDomainChange
// segment's block and txNum coverage.
type StateHistoryColdBlockSpan struct {
	FirstBlock uint64
	LastBlock  uint64
	FromTxNum  uint64
	ToTxNum    uint64
}

// StateHistoryColdBlockCoverage returns the contiguous block coverage
// [fromBlock, toBlock] and maximum covered txNum across all active
// StateDomainChange history segments in the current manifest. Returns ok=false
// when no active state-history segments exist.
func (m *Manager) StateHistoryColdBlockCoverage(ctx context.Context) (fromBlock, toBlock, toTxNum uint64, ok bool, err error) {
	spans, err := m.stateHistoryColdBlockSpans(ctx)
	if err != nil || len(spans) == 0 {
		return 0, 0, 0, false, err
	}
	fromBlock = spans[0].FirstBlock
	toBlock = spans[0].LastBlock
	toTxNum = spans[0].ToTxNum
	for _, sp := range spans[1:] {
		if (sp.FirstBlock > toBlock && sp.FirstBlock-toBlock > 1) || (sp.FromTxNum > toTxNum && sp.FromTxNum-toTxNum > 1) {
			break
		}
		if sp.LastBlock > toBlock {
			toBlock = sp.LastBlock
		}
		if sp.ToTxNum > toTxNum {
			toTxNum = sp.ToTxNum
		}
	}
	return fromBlock, toBlock, toTxNum, true, nil
}

// StateHistoryColdRetainedPrefix returns the longest contiguous active cold
// StateDomainChange prefix starting at block <= 1 whose segments ALL end at
// block <= maxBlock (excluding any segment straddling maxBlock that would be
// retired on rewind to maxBlock). Returns ok=false if no such prefix exists.
func (m *Manager) StateHistoryColdRetainedPrefix(ctx context.Context, maxBlock uint64) (toBlock, toTxNum uint64, spans []StateHistoryColdBlockSpan, ok bool, err error) {
	if maxBlock == 0 {
		return 0, 0, nil, false, nil
	}
	all, err := m.stateHistoryColdBlockSpans(ctx)
	if err != nil || len(all) == 0 {
		return 0, 0, nil, false, err
	}
	var kept []StateHistoryColdBlockSpan
	for _, sp := range all {
		if sp.LastBlock > maxBlock {
			// A split boundary is indivisible. Drop every segment that
			// depends on the discarded suffix, including chained splits.
			for len(kept) > 0 && kept[len(kept)-1].LastBlock >= sp.FirstBlock {
				sp = kept[len(kept)-1]
				kept = kept[:len(kept)-1]
			}
			if len(kept) > 0 {
				last := kept[len(kept)-1]
				toBlock, toTxNum = last.LastBlock, last.ToTxNum
			}
			break
		}
		if len(kept) == 0 {
			if sp.FirstBlock > 1 {
				return 0, 0, nil, false, nil
			}
			kept = append(kept, sp)
			toBlock = sp.LastBlock
			toTxNum = sp.ToTxNum
			continue
		}
		if (sp.FirstBlock > toBlock && sp.FirstBlock-toBlock > 1) || (sp.FromTxNum > toTxNum && sp.FromTxNum-toTxNum > 1) {
			break
		}
		// Ensure tx continuity across adjacent segments too.
		kept = append(kept, sp)
		if sp.LastBlock > toBlock {
			toBlock = sp.LastBlock
		}
		if sp.ToTxNum > toTxNum {
			toTxNum = sp.ToTxNum
		}
	}
	if len(kept) == 0 {
		return 0, 0, nil, false, nil
	}
	return toBlock, toTxNum, kept, true, nil
}

func (m *Manager) stateHistoryColdBlockSpans(ctx context.Context) ([]StateHistoryColdBlockSpan, error) {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if m == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, err
	}
	registry := DefaultDomainRegistry()
	boundsCache := m.getTxRangeBoundsCache()
	var spans []StateHistoryColdBlockSpan
	rows, _ := visibleTxRangeHistoryRows(manifest)
	for _, idx := range rows {
		seg := manifest.Segments[idx]
		if seg.FromTxNum < manifest.VisibleTxStart || seg.ToTxNum > manifest.VisibleTxEnd {
			continue
		}
		bounds, err := m.segmentTxRangeBoundsContext(ctx, manifest, registry, boundsCache, seg)
		if err != nil {
			return nil, err
		}
		if !bounds.hasBlocks || bounds.rowCount == 0 || bounds.lastBlock-bounds.firstBlock != bounds.rowCount-1 {
			// Do not certify a sparse segment or bridge it to a later one.
			break
		}
		if bounds.firstTx < seg.FromTxNum || bounds.lastTx > seg.ToTxNum {
			complete := true
			for _, block := range []uint64{bounds.firstBlock, bounds.lastBlock} {
				row, found, err := readStateTxRangeInSegmentContext(ctx, m.dir, manifest, registry, seg, block)
				if err != nil {
					return nil, err
				}
				visible, err := visibleBlockRange(ctx, m.dir, manifest, registry, seg, row)
				if err != nil {
					return nil, err
				}
				if !found || !visible {
					complete = false
					break
				}
			}
			if !complete {
				break
			}
		}
		spans = append(spans, StateHistoryColdBlockSpan{FirstBlock: bounds.firstBlock, LastBlock: bounds.lastBlock, FromTxNum: seg.FromTxNum, ToTxNum: seg.ToTxNum})
	}
	return spans, nil
}
