package snapshots

import (
	"sort"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	historyColdRangeCacheBytes        = 32 << 20
	historyColdRangeCacheEntries      = 32768
	historyColdRangeCacheMaxEntrySize = 256 << 10
)

type coldRangeLookupResult struct {
	resolved      bool
	hit           *rawdb.StateDomainChange
	searchFrom    uint64
	searchTo      uint64
	tailProof     bool
	tailHit       *rawdb.StateDomainChange
	tailCheckedTo uint64
}

type coldRangeCacheKey struct {
	flat       rawdb.StateFlatDomain
	owner      common.Address
	generation uint64
	domain     kvdomains.KVDomain
	key        string
}

type coldRangeProof struct {
	fromTx    uint64
	checkedTo uint64
	hit       *rawdb.StateDomainChange
	hydrated  bool
	bytes     int
}

type coldRangeSlot struct {
	key   coldRangeCacheKey
	proof coldRangeProof
	used  bool
}

// HistoryColdRangeCache caches verified first-change and absence-interval
// proofs across immutable published cold segments, bound strictly to the
// manifest's staging epoch, VisibleTxStart, and monotonic cold frontier.
type HistoryColdRangeCache struct {
	mu             sync.Mutex
	initialized    bool
	gen            uint64
	resetEpoch     uint64
	visibleTxStart uint64
	contiguousEnd  uint64
	slots          []coldRangeSlot
	index          map[coldRangeCacheKey]int
	free           []int
	hand           int
	usedBytes      int
}

// NewHistoryColdRangeCache creates an empty bounded cold-history range cache.
func NewHistoryColdRangeCache() *HistoryColdRangeCache {
	return &HistoryColdRangeCache{
		index: make(map[coldRangeCacheKey]int),
	}
}

// Reset discards all cached cold-history interval proofs and resets epoch state.
func (c *HistoryColdRangeCache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resetLocked()
}

func (c *HistoryColdRangeCache) resetLocked() {
	c.initialized = false
	c.gen++
	c.resetEpoch = 0
	c.visibleTxStart = 0
	c.contiguousEnd = 0
	c.slots = nil
	clear(c.index)
	c.free = nil
	c.hand = 0
	c.usedBytes = 0
}

func (c *HistoryColdRangeCache) ensureEpoch(resetEpoch, visibleTxStart uint64) uint64 {
	gen, _ := c.ensureEpochBound(resetEpoch, visibleTxStart, 0)
	return gen
}

func (c *HistoryColdRangeCache) ensureEpochBound(resetEpoch, visibleTxStart, contiguousEnd uint64) (uint64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.initialized {
		c.initialized = true
		c.resetEpoch = resetEpoch
		c.visibleTxStart = visibleTxStart
		c.contiguousEnd = contiguousEnd
		return c.gen, true
	}
	if resetEpoch != c.resetEpoch || visibleTxStart != c.visibleTxStart {
		c.resetLocked()
		c.initialized = true
		c.resetEpoch = resetEpoch
		c.visibleTxStart = visibleTxStart
		c.contiguousEnd = contiguousEnd
		return c.gen, true
	}
	if contiguousEnd > c.contiguousEnd {
		c.contiguousEnd = contiguousEnd
	}
	return c.gen, true
}

func contiguousStateDomainHistoryEndTx(manifest *Manifest) (contiguousEnd uint64, rawMaxTx uint64, hasContiguous bool) {
	if manifest == nil {
		return 0, 0, false
	}
	var segs []SegmentRef
	for _, h := range manifest.Segments {
		if h.Kind == SegmentHistory && h.normalizedDataset() == SegmentDatasetStateDomainChange {
			segs = append(segs, h)
			if h.ToTxNum > rawMaxTx {
				rawMaxTx = h.ToTxNum
			}
		}
	}
	if len(segs) == 0 {
		return 0, 0, false
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].FromTxNum != segs[j].FromTxNum {
			return segs[i].FromTxNum < segs[j].FromTxNum
		}
		return segs[i].ToTxNum < segs[j].ToTxNum
	})
	start := manifest.VisibleTxStart
	if segs[0].FromTxNum > start {
		return 0, rawMaxTx, false
	}
	curEnd := segs[0].ToTxNum
	for _, s := range segs[1:] {
		if curEnd < ^uint64(0) && s.FromTxNum > curEnd+1 {
			break
		}
		if s.ToTxNum > curEnd {
			curEnd = s.ToTxNum
		}
	}
	return curEnd, rawMaxTx, true
}

func (c *HistoryColdRangeCache) lookup(gen uint64, k coldRangeCacheKey, fromTx, effectiveTo uint64) coldRangeLookupResult {
	return c.lookupForHydrateMinTx(gen, k, fromTx, effectiveTo, 0)
}

func (c *HistoryColdRangeCache) lookupForHydrateMinTx(gen uint64, k coldRangeCacheKey, fromTx, effectiveTo, hydrateMinTx uint64) coldRangeLookupResult {
	if c == nil || fromTx > effectiveTo {
		return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != gen {
		return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
	}
	idx, ok := c.index[k]
	if !ok {
		return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
	}
	slot := &c.slots[idx]
	slot.used = true
	p := slot.proof
	hitUsable := func(hit *rawdb.StateDomainChange, hydrated bool) bool {
		if hit == nil || hydrated {
			return true
		}
		return hydrateMinTx > 0 && hit.TxNum < hydrateMinTx
	}
	if p.fromTx <= fromTx {
		if p.hit != nil {
			if fromTx <= p.hit.TxNum && p.hit.TxNum <= effectiveTo {
				if !hitUsable(p.hit, p.hydrated) {
					return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
				}
				return coldRangeLookupResult{resolved: true, hit: cloneStateDomainChangeForSegment(p.hit)}
			}
			if effectiveTo < p.hit.TxNum {
				return coldRangeLookupResult{resolved: true}
			}
			return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
		}
		if effectiveTo <= p.checkedTo {
			return coldRangeLookupResult{resolved: true}
		}
		if fromTx <= p.checkedTo {
			return coldRangeLookupResult{searchFrom: p.checkedTo + 1, searchTo: effectiveTo}
		}
		return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
	}
	// Backward-extending prefix lookup: fromTx < p.fromTx.
	// When the cached proof already covers [p.fromTx .. effectiveTo], scan only
	// the unproved prefix [fromTx .. p.fromTx - 1] and reuse the proven tail.
	if p.hit != nil && p.fromTx <= effectiveTo {
		if !hitUsable(p.hit, p.hydrated) {
			return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
		}
		return coldRangeLookupResult{
			searchFrom:    fromTx,
			searchTo:      p.fromTx - 1,
			tailProof:     true,
			tailHit:       cloneStateDomainChangeForSegment(p.hit),
			tailCheckedTo: p.hit.TxNum,
		}
	}
	if p.hit == nil && p.fromTx <= effectiveTo+1 && effectiveTo <= p.checkedTo {
		return coldRangeLookupResult{
			searchFrom:    fromTx,
			searchTo:      p.fromTx - 1,
			tailProof:     true,
			tailCheckedTo: p.checkedTo,
		}
	}
	return coldRangeLookupResult{searchFrom: fromTx, searchTo: effectiveTo}
}

func (c *HistoryColdRangeCache) record(gen uint64, k coldRangeCacheKey, origFrom, queriedFrom, effectiveTo uint64, hit *rawdb.StateDomainChange) {
	if c == nil || queriedFrom > effectiveTo {
		return
	}
	checkedTo := effectiveTo
	if hit != nil {
		if hit.TxNum < queriedFrom || hit.TxNum > effectiveTo {
			return
		}
		checkedTo = hit.TxNum
	}
	size := 256 + len(k.key)
	if hit != nil {
		size += len(hit.Key) + len(hit.Prev) + len(hit.Next)
	}
	if size > historyColdRangeCacheMaxEntrySize {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen != gen {
		return
	}
	effectiveFrom := origFrom
	idx, ok := c.index[k]
	if queriedFrom > origFrom {
		if ok {
			prev := c.slots[idx].proof
			if prev.fromTx <= origFrom && ((prev.hit == nil && prev.checkedTo < ^uint64(0) && queriedFrom <= prev.checkedTo+1) || (prev.hit != nil && queriedFrom <= prev.hit.TxNum)) {
				effectiveFrom = prev.fromTx
			} else {
				effectiveFrom = queriedFrom
			}
		} else {
			effectiveFrom = queriedFrom
		}
	} else if ok {
		prev := c.slots[idx].proof
		if prev.hit == nil && prev.fromTx <= origFrom && prev.checkedTo < ^uint64(0) && origFrom <= prev.checkedTo+1 {
			effectiveFrom = prev.fromTx
		}
	}
	if ok {
		prev := c.slots[idx].proof
		if prev.hit != nil && hit == nil && prev.fromTx <= effectiveFrom && prev.hit.TxNum > checkedTo {
			return
		}
		if hit == nil && prev.hit == nil && prev.fromTx <= effectiveFrom && prev.checkedTo < ^uint64(0) && effectiveFrom <= prev.checkedTo+1 && prev.checkedTo > checkedTo {
			checkedTo = prev.checkedTo
		}
	}
	if effectiveFrom > checkedTo {
		return
	}
	if hit != nil && (hit.TxNum < effectiveFrom || hit.TxNum > checkedTo) {
		return
	}
	hydrated := hit == nil || hit.BlockNum != 0
	if ok {
		prev := c.slots[idx].proof
		if prev.hydrated && !hydrated && prev.hit != nil && hit != nil && prev.hit.TxNum == hit.TxNum && prev.fromTx <= effectiveFrom {
			// Do not downgrade a hydrated cached hit to an unhydrated copy.
			return
		}
		c.usedBytes -= prev.bytes
		c.slots[idx] = coldRangeSlot{
			key:   k,
			proof: coldRangeProof{fromTx: effectiveFrom, checkedTo: checkedTo, hit: cloneStateDomainChangeForSegment(hit), hydrated: hydrated, bytes: size},
			used:  true,
		}
		c.usedBytes += size
		c.evictLocked(idx)
		return
	}
	c.evictForSpaceLocked(size)
	proof := coldRangeProof{fromTx: effectiveFrom, checkedTo: checkedTo, hit: cloneStateDomainChangeForSegment(hit), hydrated: hydrated, bytes: size}
	if n := len(c.free); n > 0 {
		idx := c.free[n-1]
		c.free = c.free[:n-1]
		c.slots[idx] = coldRangeSlot{key: k, proof: proof, used: true}
		c.index[k] = idx
		c.usedBytes += size
		return
	}
	_, maxEntries := activeColdRangeCacheLimits()
	if len(c.slots) < maxEntries {
		idx := len(c.slots)
		c.slots = append(c.slots, coldRangeSlot{key: k, proof: proof, used: true})
		c.index[k] = idx
		c.usedBytes += size
		return
	}
	for {
		idx := c.hand
		slot := &c.slots[idx]
		if slot.key.key == "" && slot.proof.bytes == 0 {
			*slot = coldRangeSlot{key: k, proof: proof, used: true}
			c.index[k] = idx
			c.usedBytes += size
			c.hand = (idx + 1) % len(c.slots)
			return
		}
		if !slot.used {
			delete(c.index, slot.key)
			c.usedBytes -= slot.proof.bytes
			*slot = coldRangeSlot{key: k, proof: proof, used: true}
			c.index[k] = idx
			c.usedBytes += size
			c.hand = (idx + 1) % len(c.slots)
			return
		}
		slot.used = false
		c.hand = (idx + 1) % len(c.slots)
	}
}

func (c *HistoryColdRangeCache) evictLocked(keepIdx int) {
	if len(c.slots) == 0 {
		return
	}
	maxBytes, _ := activeColdRangeCacheLimits()
	for c.usedBytes > maxBytes && len(c.index) > 1 {
		idx := c.hand
		if idx != keepIdx {
			slot := &c.slots[idx]
			if slot.proof.bytes > 0 {
				if !slot.used {
					delete(c.index, slot.key)
					c.usedBytes -= slot.proof.bytes
					*slot = coldRangeSlot{}
					c.free = append(c.free, idx)
				} else {
					slot.used = false
				}
			}
		}
		c.hand = (idx + 1) % len(c.slots)
	}
}

func (c *HistoryColdRangeCache) evictForSpaceLocked(needed int) {
	if len(c.slots) == 0 {
		return
	}
	maxBytes, maxEntries := activeColdRangeCacheLimits()
	for len(c.index) > 0 && (len(c.index) >= maxEntries || c.usedBytes+needed > maxBytes) {
		idx := c.hand
		slot := &c.slots[idx]
		if slot.proof.bytes > 0 {
			if !slot.used {
				delete(c.index, slot.key)
				c.usedBytes -= slot.proof.bytes
				*slot = coldRangeSlot{}
				c.free = append(c.free, idx)
			} else {
				slot.used = false
			}
		}
		c.hand = (idx + 1) % len(c.slots)
	}
}
