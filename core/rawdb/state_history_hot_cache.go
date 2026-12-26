package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
	"github.com/tronprotocol/go-tron/common"
)

var stateHistoryPackCRC32C = crc32.MakeTable(crc32.Castagnoli)

const (
	stateHistoryHotChunkCacheBytes       = uint64(16 << 20)
	stateHistoryHotChunkCacheEntries     = 1024
	stateHistoryHotOwnerBlockCacheBytes  = 16 << 20
	stateHistoryHotOwnerBlockEntries     = 16384
	stateHistoryHotOwnerBlockMaxBytes    = 128 << 10
	stateHistoryHotOwnerBlockMaxKeys     = 512
	stateHistoryHotKeyBlockCacheBytes    = 8 << 20
	stateHistoryHotKeyBlockEntries       = 32768
	stateHistoryHotKeyBlockMaxEntryBytes = 64 << 10
	stateHistorySolidPostingCacheBytes   = 8 << 20
	stateHistorySolidPostingCacheEntries = 8192
	stateHistorySolidPostingMaxEntrySize = 256 << 10
)

type hotTailOwnerBlockKey struct {
	blockNum uint64
	digest   [32]byte
	owner    common.Address
}

type hotTailOwnerBlockEntry struct {
	empty bool
	minTx uint64
	maxTx uint64
	byKey map[string]*StateDomainChange
	bytes int
}

type hotTailOwnerBlockSlot struct {
	key   hotTailOwnerBlockKey
	entry *hotTailOwnerBlockEntry
	used  bool
}

type hotTailKeyBlockKey struct {
	blockNum  uint64
	digest    [32]byte
	latestKey string
}

type hotTailKeyBlockEntry struct {
	hit   *StateDomainChange
	bytes int
}

type hotTailKeyBlockSlot struct {
	key   hotTailKeyBlockKey
	entry hotTailKeyBlockEntry
	used  bool
	valid bool
}

type hotTailBlockRef struct {
	blockNum uint64
	digest   [32]byte
}

type hotTailRequestOwnerSummary struct {
	from, to, targetTx, headTx uint64
	byKey                      map[string]*StateDomainChange
	blocks                     []hotTailBlockRef
	bytes                      int
}

type solidPostingProof struct {
	fromBlock   uint64
	checkedTo   uint64
	prunedHotTx uint64
	hit         *StateDomainChange
	bytes       int
}

var (
	hotHistoryPruneInFlight atomic.Int64
	hotHistoryPruneEpoch    atomic.Uint64
)

// EnterHotHistoryPrune brackets any physical hot state-history or posting
// deletion batch through StageSnapshotHotPrune publication. While a prune
// batch is in flight, StateHistoryHotTailCache refuses to cache new posting
// proofs and bumps its epoch on entry and exit so older pinned MVCC archive
// readers cannot be poisoned by negative proofs observed after hot deletion.
func EnterHotHistoryPrune() func() {
	hotHistoryPruneEpoch.Add(1)
	hotHistoryPruneInFlight.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			hotHistoryPruneInFlight.Add(-1)
			hotHistoryPruneEpoch.Add(1)
		})
	}
}

type solidPostingSlot struct {
	key   string
	proof solidPostingProof
	used  bool
}

// StateHistoryHotTailCache bounds cross-request in-memory caching for hot-tail
// shared chunk payloads, compact owner-block maps, large-owner per-key proofs,
// and solidified hot-Pebble posting interval proofs.
type StateHistoryHotTailCache struct {
	chunkMu sync.Mutex
	chunks  *StateHistoryChunkCache

	ownerMu        sync.Mutex
	ownerSlots     []hotTailOwnerBlockSlot
	ownerIndex     map[hotTailOwnerBlockKey]int
	ownerFree      []int
	ownerHand      int
	ownerUsedBytes int

	keyMu        sync.Mutex
	keySlots     []hotTailKeyBlockSlot
	keyIndex     map[hotTailKeyBlockKey]int
	keyFree      []int
	keyHand      int
	keyUsedBytes int

	postingMu        sync.Mutex
	postingGen       uint64
	pruneEpoch       uint64
	postingSlots     []solidPostingSlot
	postingIndex     map[string]int
	postingFree      []int
	postingHand      int
	postingUsedBytes int
}

// NewStateHistoryHotTailCache creates an empty bounded hot-tail & posting cache.
func NewStateHistoryHotTailCache() *StateHistoryHotTailCache {
	return &StateHistoryHotTailCache{
		chunks:       newStateHistoryChunkCache(stateHistoryHotChunkCacheBytes, stateHistoryHotChunkCacheEntries, nil),
		ownerIndex:   make(map[hotTailOwnerBlockKey]int),
		keyIndex:     make(map[hotTailKeyBlockKey]int),
		postingIndex: make(map[string]int),
		pruneEpoch:   hotHistoryPruneEpoch.Load(),
	}
}

// Reset discards all cached chunk payloads, owner/key block entries, and solidified posting proofs.
func (c *StateHistoryHotTailCache) Reset() {
	if c == nil {
		return
	}
	c.chunkMu.Lock()
	c.chunks = newStateHistoryChunkCache(stateHistoryHotChunkCacheBytes, stateHistoryHotChunkCacheEntries, nil)
	c.chunkMu.Unlock()

	c.ownerMu.Lock()
	c.ownerSlots = nil
	clear(c.ownerIndex)
	c.ownerFree = nil
	c.ownerHand = 0
	c.ownerUsedBytes = 0
	c.ownerMu.Unlock()

	c.keyMu.Lock()
	c.keySlots = nil
	clear(c.keyIndex)
	c.keyFree = nil
	c.keyHand = 0
	c.keyUsedBytes = 0
	c.keyMu.Unlock()

	c.postingMu.Lock()
	c.postingGen++
	c.postingSlots = nil
	clear(c.postingIndex)
	c.postingFree = nil
	c.postingHand = 0
	c.postingUsedBytes = 0
	c.postingMu.Unlock()
}

func (c *StateHistoryHotTailCache) chunkCache() *StateHistoryChunkCache {
	if c == nil {
		return nil
	}
	c.chunkMu.Lock()
	ch := c.chunks
	c.chunkMu.Unlock()
	return ch
}

func (c *StateHistoryHotTailCache) getOwnerBlock(blockNum uint64, digest [32]byte, owner common.Address) *hotTailOwnerBlockEntry {
	if c == nil {
		return nil
	}
	key := hotTailOwnerBlockKey{blockNum: blockNum, digest: digest, owner: owner}
	c.ownerMu.Lock()
	defer c.ownerMu.Unlock()
	idx, ok := c.ownerIndex[key]
	if !ok {
		return nil
	}
	c.ownerSlots[idx].used = true
	return c.ownerSlots[idx].entry
}

func (c *StateHistoryHotTailCache) putOwnerBlock(blockNum uint64, digest [32]byte, owner common.Address, entry *hotTailOwnerBlockEntry) {
	if c == nil || entry == nil || entry.bytes <= 0 || entry.bytes > stateHistoryHotOwnerBlockMaxBytes {
		return
	}
	key := hotTailOwnerBlockKey{blockNum: blockNum, digest: digest, owner: owner}
	c.ownerMu.Lock()
	defer c.ownerMu.Unlock()
	if idx, ok := c.ownerIndex[key]; ok {
		c.ownerSlots[idx].used = true
		return
	}
	for len(c.ownerIndex) > 0 && (len(c.ownerIndex) >= stateHistoryHotOwnerBlockEntries || c.ownerUsedBytes+entry.bytes > stateHistoryHotOwnerBlockCacheBytes) {
		idx := c.ownerHand
		slot := &c.ownerSlots[idx]
		if slot.entry != nil {
			if !slot.used {
				delete(c.ownerIndex, slot.key)
				c.ownerUsedBytes -= slot.entry.bytes
				slot.entry = nil
				c.ownerFree = append(c.ownerFree, idx)
			} else {
				slot.used = false
			}
		}
		c.ownerHand = (c.ownerHand + 1) % len(c.ownerSlots)
	}
	if n := len(c.ownerFree); n > 0 {
		idx := c.ownerFree[n-1]
		c.ownerFree = c.ownerFree[:n-1]
		c.ownerSlots[idx] = hotTailOwnerBlockSlot{key: key, entry: entry, used: true}
		c.ownerIndex[key] = idx
		c.ownerUsedBytes += entry.bytes
		return
	}
	if len(c.ownerSlots) < stateHistoryHotOwnerBlockEntries {
		idx := len(c.ownerSlots)
		c.ownerSlots = append(c.ownerSlots, hotTailOwnerBlockSlot{key: key, entry: entry, used: true})
		c.ownerIndex[key] = idx
		c.ownerUsedBytes += entry.bytes
		return
	}
	for {
		slot := &c.ownerSlots[c.ownerHand]
		if slot.entry == nil {
			*slot = hotTailOwnerBlockSlot{key: key, entry: entry, used: true}
			c.ownerIndex[key] = c.ownerHand
			c.ownerUsedBytes += entry.bytes
			c.ownerHand = (c.ownerHand + 1) % len(c.ownerSlots)
			return
		}
		c.ownerHand = (c.ownerHand + 1) % len(c.ownerSlots)
	}
}

func (c *StateHistoryHotTailCache) getKeyBlock(blockNum uint64, digest [32]byte, latestKey string) (*StateDomainChange, bool) {
	if c == nil {
		return nil, false
	}
	key := hotTailKeyBlockKey{blockNum: blockNum, digest: digest, latestKey: latestKey}
	c.keyMu.Lock()
	defer c.keyMu.Unlock()
	idx, ok := c.keyIndex[key]
	if !ok {
		return nil, false
	}
	slot := &c.keySlots[idx]
	slot.used = true
	if slot.entry.hit == nil {
		return nil, true
	}
	return cloneStateDomainChange(slot.entry.hit), true
}

func (c *StateHistoryHotTailCache) putKeyBlock(blockNum uint64, digest [32]byte, latestKey string, hit *StateDomainChange) {
	if c == nil || latestKey == "" {
		return
	}
	c.keyMu.Lock()
	c.putKeyBlockLocked(blockNum, digest, latestKey, hit)
	c.keyMu.Unlock()
}

func (c *StateHistoryHotTailCache) putKeyBlocksFromSummary(blocks []hotTailBlockRef, latestKey string, hit *StateDomainChange) {
	if c == nil || latestKey == "" || len(blocks) == 0 {
		return
	}
	c.keyMu.Lock()
	defer c.keyMu.Unlock()
	for _, b := range blocks {
		if hit == nil || b.blockNum < hit.BlockNum {
			c.putKeyBlockLocked(b.blockNum, b.digest, latestKey, nil)
		} else if b.blockNum == hit.BlockNum {
			c.putKeyBlockLocked(b.blockNum, b.digest, latestKey, hit)
			return
		}
	}
}

func (c *StateHistoryHotTailCache) putKeyBlockLocked(blockNum uint64, digest [32]byte, latestKey string, hit *StateDomainChange) {
	size := 160 + len(latestKey)
	if hit != nil {
		size += len(hit.Key) + len(hit.Prev) + len(hit.Next)
	}
	if size > stateHistoryHotKeyBlockMaxEntryBytes {
		return
	}
	key := hotTailKeyBlockKey{blockNum: blockNum, digest: digest, latestKey: latestKey}
	if idx, ok := c.keyIndex[key]; ok {
		c.keySlots[idx].used = true
		return
	}
	entry := hotTailKeyBlockEntry{hit: cloneStateDomainChange(hit), bytes: size}
	for len(c.keyIndex) > 0 && (len(c.keyIndex) >= stateHistoryHotKeyBlockEntries || c.keyUsedBytes+size > stateHistoryHotKeyBlockCacheBytes) {
		idx := c.keyHand
		slot := &c.keySlots[idx]
		if slot.valid {
			if !slot.used {
				delete(c.keyIndex, slot.key)
				c.keyUsedBytes -= slot.entry.bytes
				*slot = hotTailKeyBlockSlot{}
				c.keyFree = append(c.keyFree, idx)
			} else {
				slot.used = false
			}
		}
		c.keyHand = (c.keyHand + 1) % len(c.keySlots)
	}
	if n := len(c.keyFree); n > 0 {
		idx := c.keyFree[n-1]
		c.keyFree = c.keyFree[:n-1]
		c.keySlots[idx] = hotTailKeyBlockSlot{key: key, entry: entry, used: true, valid: true}
		c.keyIndex[key] = idx
		c.keyUsedBytes += size
		return
	}
	if len(c.keySlots) < stateHistoryHotKeyBlockEntries {
		idx := len(c.keySlots)
		c.keySlots = append(c.keySlots, hotTailKeyBlockSlot{key: key, entry: entry, used: true, valid: true})
		c.keyIndex[key] = idx
		c.keyUsedBytes += size
		return
	}
	for {
		slot := &c.keySlots[c.keyHand]
		if !slot.valid {
			*slot = hotTailKeyBlockSlot{key: key, entry: entry, used: true, valid: true}
			c.keyIndex[key] = c.keyHand
			c.keyUsedBytes += size
			c.keyHand = (c.keyHand + 1) % len(c.keySlots)
			return
		}
		c.keyHand = (c.keyHand + 1) % len(c.keySlots)
	}
}

func (c *StateHistoryHotTailCache) syncPruneEpochLocked() {
	cur := hotHistoryPruneEpoch.Load()
	if c.pruneEpoch == cur {
		return
	}
	c.pruneEpoch = cur
	c.postingGen++
	c.postingSlots = nil
	clear(c.postingIndex)
	c.postingFree = nil
	c.postingHand = 0
	c.postingUsedBytes = 0
}

func (c *StateHistoryHotTailCache) lookupSolidPosting(latestKey []byte, fromBlock, toBlock, targetTx, headTx uint64) (hit *StateDomainChange, resolved bool, resumeFrom uint64, gen uint64) {
	return c.lookupSolidPostingWithPruneTx(latestKey, fromBlock, toBlock, targetTx, headTx, 0)
}

func (c *StateHistoryHotTailCache) lookupSolidPostingWithPruneTx(latestKey []byte, fromBlock, toBlock, targetTx, headTx, callerPrunedHotTx uint64) (hit *StateDomainChange, resolved bool, resumeFrom uint64, gen uint64) {
	if c == nil {
		return nil, false, fromBlock, 0
	}
	c.postingMu.Lock()
	defer c.postingMu.Unlock()
	c.syncPruneEpochLocked()
	gen = c.postingGen
	if fromBlock > toBlock || hotHistoryPruneInFlight.Load() > 0 {
		return nil, false, fromBlock, gen
	}
	idx, ok := c.postingIndex[string(latestKey)]
	if !ok {
		return nil, false, fromBlock, gen
	}
	slot := &c.postingSlots[idx]
	slot.used = true
	p := slot.proof
	if p.fromBlock > fromBlock || p.prunedHotTx > callerPrunedHotTx {
		return nil, false, fromBlock, gen
	}
	if p.hit != nil {
		if fromBlock <= p.hit.BlockNum && p.hit.BlockNum <= toBlock {
			if p.hit.TxNum > targetTx && p.hit.TxNum <= headTx {
				return cloneStateDomainChange(p.hit), true, 0, gen
			}
			return nil, false, fromBlock, gen
		}
		if toBlock < p.hit.BlockNum {
			return nil, true, 0, gen
		}
		return nil, false, fromBlock, gen
	}
	if toBlock <= p.checkedTo {
		return nil, true, 0, gen
	}
	if fromBlock <= p.checkedTo {
		return nil, false, p.checkedTo + 1, gen
	}
	return nil, false, fromBlock, gen
}

func (c *StateHistoryHotTailCache) recordSolidPosting(gen uint64, latestKey []byte, origFrom, queriedFrom, checkedTo uint64, hit *StateDomainChange) {
	c.recordSolidPostingWithPruneTx(gen, latestKey, origFrom, queriedFrom, checkedTo, 0, hit)
}

func (c *StateHistoryHotTailCache) recordSolidPostingWithPruneTx(gen uint64, latestKey []byte, origFrom, queriedFrom, checkedTo, callerPrunedHotTx uint64, hit *StateDomainChange) {
	if c == nil || queriedFrom > checkedTo || hotHistoryPruneInFlight.Load() > 0 {
		return
	}
	if hit != nil {
		if hit.BlockNum < queriedFrom || hit.BlockNum > checkedTo {
			return
		}
		checkedTo = hit.BlockNum
	}
	size := 256 + len(latestKey)
	if hit != nil {
		size += len(hit.Key) + len(hit.Prev) + len(hit.Next)
	}
	if size > stateHistorySolidPostingMaxEntrySize {
		return
	}
	keyStr := string(latestKey)
	c.postingMu.Lock()
	defer c.postingMu.Unlock()
	c.syncPruneEpochLocked()
	if c.postingGen != gen || hotHistoryPruneInFlight.Load() > 0 {
		return
	}
	effectiveFrom := origFrom
	idx, ok := c.postingIndex[keyStr]
	samePruneHorizon := ok && c.postingSlots[idx].proof.prunedHotTx == callerPrunedHotTx
	if queriedFrom > origFrom {
		if samePruneHorizon {
			prev := c.postingSlots[idx].proof
			if prev.fromBlock <= origFrom && ((prev.hit == nil && prev.checkedTo < ^uint64(0) && queriedFrom <= prev.checkedTo+1) || (prev.hit != nil && queriedFrom <= prev.hit.BlockNum)) {
				effectiveFrom = prev.fromBlock
			} else {
				effectiveFrom = queriedFrom
			}
		} else {
			effectiveFrom = queriedFrom
		}
	} else if samePruneHorizon {
		prev := c.postingSlots[idx].proof
		if prev.hit == nil && prev.fromBlock <= origFrom && prev.checkedTo < ^uint64(0) && origFrom <= prev.checkedTo+1 {
			effectiveFrom = prev.fromBlock
		}
	}
	if samePruneHorizon {
		prev := c.postingSlots[idx].proof
		if prev.hit != nil && hit == nil && prev.fromBlock <= effectiveFrom && prev.hit.BlockNum > checkedTo {
			// Retain the stricter already-known hit proof rather than overwriting with a narrower absence.
			return
		}
		if hit == nil && prev.hit == nil && prev.fromBlock <= effectiveFrom && prev.checkedTo < ^uint64(0) && effectiveFrom <= prev.checkedTo+1 && prev.checkedTo > checkedTo {
			checkedTo = prev.checkedTo
		}
	}
	if effectiveFrom > checkedTo {
		return
	}
	if hit != nil && (hit.BlockNum < effectiveFrom || hit.BlockNum > checkedTo) {
		return
	}
	if ok {
		prev := c.postingSlots[idx].proof
		c.postingUsedBytes -= prev.bytes
		c.postingSlots[idx] = solidPostingSlot{
			key:   keyStr,
			proof: solidPostingProof{fromBlock: effectiveFrom, checkedTo: checkedTo, prunedHotTx: callerPrunedHotTx, hit: cloneStateDomainChange(hit), bytes: size},
			used:  true,
		}
		c.postingUsedBytes += size
		c.evictSolidPostingsLocked(idx)
		return
	}
	c.evictSolidPostingsForSpaceLocked(size)
	proof := solidPostingProof{fromBlock: effectiveFrom, checkedTo: checkedTo, prunedHotTx: callerPrunedHotTx, hit: cloneStateDomainChange(hit), bytes: size}
	if n := len(c.postingFree); n > 0 {
		idx := c.postingFree[n-1]
		c.postingFree = c.postingFree[:n-1]
		c.postingSlots[idx] = solidPostingSlot{key: keyStr, proof: proof, used: true}
		c.postingIndex[keyStr] = idx
		c.postingUsedBytes += size
		return
	}
	if len(c.postingSlots) < stateHistorySolidPostingCacheEntries {
		idx := len(c.postingSlots)
		c.postingSlots = append(c.postingSlots, solidPostingSlot{key: keyStr, proof: proof, used: true})
		c.postingIndex[keyStr] = idx
		c.postingUsedBytes += size
		return
	}
	for {
		slot := &c.postingSlots[c.postingHand]
		if slot.key == "" {
			*slot = solidPostingSlot{key: keyStr, proof: proof, used: true}
			c.postingIndex[keyStr] = c.postingHand
			c.postingUsedBytes += size
			c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
			return
		}
		if !slot.used {
			delete(c.postingIndex, slot.key)
			c.postingUsedBytes -= slot.proof.bytes
			*slot = solidPostingSlot{key: keyStr, proof: proof, used: true}
			c.postingIndex[keyStr] = c.postingHand
			c.postingUsedBytes += size
			c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
			return
		}
		slot.used = false
		c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
	}
}

func (c *StateHistoryHotTailCache) evictSolidPostingsLocked(keepIdx int) {
	if len(c.postingSlots) == 0 {
		return
	}
	for c.postingUsedBytes > stateHistorySolidPostingCacheBytes && len(c.postingIndex) > 1 {
		idx := c.postingHand
		if idx != keepIdx {
			slot := &c.postingSlots[idx]
			if slot.key != "" {
				if !slot.used {
					delete(c.postingIndex, slot.key)
					c.postingUsedBytes -= slot.proof.bytes
					*slot = solidPostingSlot{}
					c.postingFree = append(c.postingFree, idx)
				} else {
					slot.used = false
				}
			}
		}
		c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
	}
}

func (c *StateHistoryHotTailCache) evictSolidPostingsForSpaceLocked(needed int) {
	if len(c.postingSlots) == 0 {
		return
	}
	for len(c.postingIndex) > 0 && (len(c.postingIndex) >= stateHistorySolidPostingCacheEntries || c.postingUsedBytes+needed > stateHistorySolidPostingCacheBytes) {
		idx := c.postingHand
		slot := &c.postingSlots[idx]
		if slot.key != "" {
			if !slot.used {
				delete(c.postingIndex, slot.key)
				c.postingUsedBytes -= slot.proof.bytes
				*slot = solidPostingSlot{}
				c.postingFree = append(c.postingFree, idx)
			} else {
				slot.used = false
			}
		}
		c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
	}
}

// stateHistoryPackDigest computes a fast in-memory cache invalidation token
// identifying the exact hot-tail pack bytes for blockNum. Shared packs reuse
// their embedded header digest; other packs combine hardware-accelerated
// xxhash64 + CRC32C + length/boundary words (~12x faster than SHA-256).
func stateHistoryPackDigest(value []byte, blockNum uint64) ([32]byte, bool) {
	if isStateHistorySharedPack(value) {
		_, _, _, digest, err := sharedStateHistoryPackHeader(value, blockNum)
		if err != nil {
			return [32]byte{}, false
		}
		return digest, true
	}
	var out [32]byte
	h1 := xxhash.Sum64(value)
	var d xxhash.Digest
	var salt [16]byte
	binary.BigEndian.PutUint64(salt[:8], blockNum^0x9e3779b97f4a7c15)
	binary.BigEndian.PutUint64(salt[8:], uint64(len(value))^0xbf58476d1ce4e5b9)
	_, _ = d.Write(salt[:])
	_, _ = d.Write(value)
	h2 := d.Sum64()
	c32 := crc32.Checksum(value, stateHistoryPackCRC32C)
	binary.BigEndian.PutUint64(out[0:8], h1)
	binary.BigEndian.PutUint64(out[8:16], h2)
	binary.BigEndian.PutUint32(out[16:20], c32)
	binary.BigEndian.PutUint32(out[20:24], uint32(len(value)))
	binary.BigEndian.PutUint64(out[24:32], uint64(len(value))^blockNum)
	return out, true
}

func isEarlierStateDomainChange(a, b *StateDomainChange) bool {
	if a.BlockNum != b.BlockNum {
		return a.BlockNum < b.BlockNum
	}
	if a.TxNum != b.TxNum {
		return a.TxNum < b.TxNum
	}
	return a.Seq < b.Seq
}

func backfillKeyBlocksFromSummary(hotCache *StateHistoryHotTailCache, blocks []hotTailBlockRef, latestKey string, hit *StateDomainChange) {
	if hotCache == nil || latestKey == "" || len(blocks) == 0 {
		return
	}
	hotCache.putKeyBlocksFromSummary(blocks, latestKey, hit)
}

// readFirstStateHistoryTailOwnerKeys resolves earliest tail mutations for one
// owner and exact canonical keys (`canonicalLatestKey -> callerKey`). Compact
// owners (such as SystemAccountAddress and regular accounts) use owner-span
// selective decoding + per-(block, digest, owner) caching, while high-churn
// owners (e.g. USDT) use bounded per-request summaries and per-(block, digest, key)
// point proofs so unrelated account mutations never pollute the cache.
func readFirstStateHistoryTailOwnerKeys(
	ctx context.Context,
	view *stateHistoryQueryTailView,
	directFrom, headBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	wantedLatest map[string]string,
	first map[string]*StateDomainChange,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if directFrom > headBlock || targetTxNum >= headTxNum || len(wantedLatest) == 0 {
		return nil
	}

	view.mu.Lock()
	summary := view.ownerTailFirst[owner]
	totalBudget := view.budget
	if totalBudget <= 0 {
		totalBudget = stateHistoryQueryTailBytes
	}
	totalMaxRows := view.maxRows
	if totalMaxRows <= 0 {
		totalMaxRows = stateHistoryQueryTailRows
	}
	oldBytes, oldRows := 0, 0
	if summary != nil {
		oldBytes, oldRows = summary.bytes, len(summary.byKey)
	}
	ownerLimitReached := summary == nil && len(view.ownerTailFirst)+len(view.entries) >= stateHistoryQueryTailOwners
	reqSummaryBudget := totalBudget - (view.used - oldBytes)
	reqSummaryMaxRows := totalMaxRows - (view.rows - oldRows)
	view.mu.Unlock()
	if summary != nil && summary.from == directFrom && summary.to == headBlock && summary.targetTx == targetTxNum && summary.headTx == headTxNum {
		for kStr, callerKey := range wantedLatest {
			row := summary.byKey[kStr]
			if row != nil {
				first[callerKey] = cloneStateDomainChange(row)
				delete(wantedLatest, kStr)
			}
			backfillKeyBlocksFromSummary(view.hotCache, summary.blocks, kStr, row)
		}
		return nil
	}

	var start [8]byte
	binary.BigEndian.PutUint64(start[:], directFrom)
	it := view.StateKVHistoryReader.NewIterator(stateChangeSetPrefix, start[:])
	defer it.Release()

	type compactSeed struct {
		ref   hotTailBlockRef
		entry *hotTailOwnerBlockEntry
	}

	const (
		hotTailBlockRefCost = 48
		compactSeedBaseCost = 64
	)

	var (
		block     uint64
		haveBlock bool
		seq0Value []byte
		repairs   map[uint64]*StateDomainChange
		scratch   StateDomainChange
		keyBuf    []byte

		precedingCompact      []compactSeed
		precedingCompactBytes int
		sawLargeOwner         bool
		stoppedEarly          bool

		reqSummary          *hotTailRequestOwnerSummary
		reqSummaryBytes     int
		reqSummaryAbandoned = ownerLimitReached || reqSummaryBudget <= 128 || reqSummaryMaxRows <= 0
	)

	abandonReqSummary := func() {
		reqSummaryAbandoned = true
		if reqSummary != nil {
			reqSummary.byKey = nil
			reqSummary.blocks = nil
			reqSummary = nil
		}
		precedingCompact = nil
		precedingCompactBytes = 0
	}

	recordSummaryRow := func(kStr string, row *StateDomainChange) {
		if reqSummaryAbandoned || reqSummary == nil {
			return
		}
		if existing, exists := reqSummary.byKey[kStr]; exists {
			if !isEarlierStateDomainChange(row, existing) {
				return
			}
			delta := (len(row.Key) + len(row.Prev) + len(row.Next)) - (len(existing.Key) + len(existing.Prev) + len(existing.Next))
			if reqSummaryBytes+delta > reqSummaryBudget {
				abandonReqSummary()
				return
			}
			reqSummary.byKey[kStr] = cloneStateDomainChange(row)
			reqSummaryBytes += delta
			return
		}
		sz := 256 + len(kStr) + len(row.Key) + len(row.Prev) + len(row.Next)
		if reqSummaryBytes+sz > reqSummaryBudget || len(reqSummary.byKey)+1 > reqSummaryMaxRows {
			abandonReqSummary()
			return
		}
		reqSummary.byKey[kStr] = cloneStateDomainChange(row)
		reqSummaryBytes += sz
	}

	ensureReqSummary := func() {
		if reqSummaryAbandoned || reqSummary != nil {
			return
		}
		reqSummary = &hotTailRequestOwnerSummary{
			from:     directFrom,
			to:       headBlock,
			targetTx: targetTxNum,
			headTx:   headTxNum,
			byKey:    make(map[string]*StateDomainChange),
		}
		reqSummaryBytes = 128
		for _, seed := range precedingCompact {
			if seed.entry == nil {
				abandonReqSummary()
				return
			}
			if !seed.entry.empty {
				for kStr, row := range seed.entry.byKey {
					recordSummaryRow(kStr, row)
					if reqSummaryAbandoned {
						return
					}
				}
			}
			if reqSummaryBytes+hotTailBlockRefCost > reqSummaryBudget {
				abandonReqSummary()
				return
			}
			reqSummary.blocks = append(reqSummary.blocks, seed.ref)
			reqSummaryBytes += hotTailBlockRefCost
		}
		precedingCompact = nil
		precedingCompactBytes = 0
	}

	recordCompactBlock := func(num uint64, digest [32]byte, digestOK bool, entry *hotTailOwnerBlockEntry) {
		if reqSummaryAbandoned || !digestOK || entry == nil {
			abandonReqSummary()
			return
		}
		cleanForWindow := entry.empty || (targetTxNum < entry.minTx && entry.maxTx <= headTxNum)
		if !cleanForWindow {
			abandonReqSummary()
			return
		}
		ref := hotTailBlockRef{blockNum: num, digest: digest}
		if reqSummary != nil {
			if !entry.empty {
				for kStr, row := range entry.byKey {
					recordSummaryRow(kStr, row)
					if reqSummaryAbandoned {
						return
					}
				}
			}
			if reqSummaryBytes+hotTailBlockRefCost > reqSummaryBudget {
				abandonReqSummary()
				return
			}
			reqSummary.blocks = append(reqSummary.blocks, ref)
			reqSummaryBytes += hotTailBlockRefCost
			return
		}
		entryBytes := entry.bytes
		if entryBytes < 0 {
			entryBytes = 0
		}
		seedCost := compactSeedBaseCost + entryBytes
		if precedingCompactBytes+seedCost > reqSummaryBudget {
			abandonReqSummary()
			return
		}
		precedingCompact = append(precedingCompact, compactSeed{ref: ref, entry: entry})
		precedingCompactBytes += seedCost
	}

	recordRow := func(row *StateDomainChange) {
		if row.Owner != owner || !stateDomainChangeInTxWindow(row, targetTxNum, headTxNum) {
			return
		}
		var err error
		keyBuf, err = appendStateDomainChangeLatestKey(keyBuf[:0], row)
		if err != nil {
			return
		}
		kStr := string(keyBuf)
		recordSummaryRow(kStr, row)
		if callerKey, ok := wantedLatest[kStr]; ok {
			first[callerKey] = cloneStateDomainChange(row)
			delete(wantedLatest, kStr)
		}
	}

	flushBlock := func(num uint64) (bool, error) {
		if !haveBlock || (len(seq0Value) == 0 && len(repairs) == 0) {
			return len(wantedLatest) > 0, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(repairs) == 0 && len(seq0Value) > 0 {
			digest, digestOK := stateHistoryPackDigest(seq0Value, num)
			var ownerEntry *hotTailOwnerBlockEntry
			if digestOK && view.hotCache != nil {
				ownerEntry = view.hotCache.getOwnerBlock(num, digest, owner)
			}
			if ownerEntry != nil {
				if ownerEntry.empty {
					recordCompactBlock(num, digest, digestOK, ownerEntry)
					return len(wantedLatest) > 0, nil
				}
				if targetTxNum < ownerEntry.minTx && ownerEntry.maxTx <= headTxNum {
					for kStr, callerKey := range wantedLatest {
						if row := ownerEntry.byKey[kStr]; row != nil {
							first[callerKey] = cloneStateDomainChange(row)
							delete(wantedLatest, kStr)
						}
					}
					recordCompactBlock(num, digest, digestOK, ownerEntry)
					if len(wantedLatest) == 0 {
						stoppedEarly = true
						return false, nil
					}
					return true, nil
				}
				// Sub-block TxNum boundary: fall through to exact single-owner decode without mutating ownerBlocks.
				abandonReqSummary()
			}

			// Check per-key cache when ownerEntry was a miss (typically large high-churn owners).
			unresolved := make(map[string]struct{}, len(wantedLatest))
			if ownerEntry == nil && digestOK && view.hotCache != nil {
				for kStr, callerKey := range wantedLatest {
					hit, ok := view.hotCache.getKeyBlock(num, digest, kStr)
					if ok {
						if hit == nil {
							continue
						}
						if hit.TxNum > targetTxNum && hit.TxNum <= headTxNum {
							first[callerKey] = hit
							delete(wantedLatest, kStr)
							continue
						}
					}
					unresolved[kStr] = struct{}{}
				}
				if len(unresolved) == 0 {
					// We skipped decoding this block's non-wanted rows; never publish an incomplete per-request summary.
					abandonReqSummary()
					if len(wantedLatest) == 0 {
						stoppedEarly = true
						return false, nil
					}
					return true, nil
				}
			} else {
				for kStr := range wantedLatest {
					unresolved[kStr] = struct{}{}
				}
			}

			var (
				ownerBuild       *hotTailOwnerBlockEntry
				ownerTooLarge    bool
				skipBlockCache   bool
				ownerEmpty       = true
				ownerMinTx       = uint64(^uint64(0))
				ownerMaxTx       uint64
				blockFirstWanted = make(map[string]*StateDomainChange, len(unresolved))
			)
			canCacheOwner := ownerEntry == nil && digestOK && view.hotCache != nil
			if canCacheOwner {
				ownerBuild = &hotTailOwnerBlockEntry{
					byKey: make(map[string]*StateDomainChange),
					bytes: 128,
				}
			}

			visitOwnerRow := func(row *StateDomainChange) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if row.Owner != owner {
					return true, nil
				}
				ownerEmpty = false
				if row.TxNum < ownerMinTx {
					ownerMinTx = row.TxNum
				}
				if row.TxNum > ownerMaxTx {
					ownerMaxTx = row.TxNum
				}
				inTxWindow := stateDomainChangeInTxWindow(row, targetTxNum, headTxNum)
				if !inTxWindow {
					abandonReqSummary()
				}
				var kerr error
				keyBuf, kerr = appendStateDomainChangeLatestKey(keyBuf[:0], row)
				if kerr != nil {
					skipBlockCache = true
					ownerTooLarge = true
					if ownerBuild != nil {
						ownerBuild.byKey = nil
					}
					abandonReqSummary()
				} else {
					kStr := string(keyBuf)
					if ownerBuild != nil && !ownerTooLarge {
						prev, exists := ownerBuild.byKey[kStr]
						if !exists || row.TxNum < prev.TxNum || (row.TxNum == prev.TxNum && row.Seq < prev.Seq) {
							sz := 0
							if !exists {
								sz = 192 + len(kStr) + len(row.Key) + len(row.Prev) + len(row.Next)
							} else {
								sz = (len(row.Key) + len(row.Prev) + len(row.Next)) - (len(prev.Key) + len(prev.Prev) + len(prev.Next))
							}
							if (!exists && len(ownerBuild.byKey)+1 > stateHistoryHotOwnerBlockMaxKeys) || ownerBuild.bytes+sz > stateHistoryHotOwnerBlockMaxBytes {
								ownerTooLarge = true
								if !reqSummaryAbandoned {
									if !sawLargeOwner {
										sawLargeOwner = true
										ensureReqSummary()
									}
									if !reqSummaryAbandoned && reqSummary != nil {
										for earlyKey, earlyRow := range ownerBuild.byKey {
											recordSummaryRow(earlyKey, earlyRow)
											if reqSummaryAbandoned {
												break
											}
										}
									}
								}
								ownerBuild.byKey = nil
							} else {
								ownerBuild.byKey[kStr] = cloneStateDomainChange(row)
								ownerBuild.bytes += sz
							}
						}
					}
					if _, watch := unresolved[kStr]; watch {
						prev, exists := blockFirstWanted[kStr]
						if !exists || row.TxNum < prev.TxNum || (row.TxNum == prev.TxNum && row.Seq < prev.Seq) {
							blockFirstWanted[kStr] = cloneStateDomainChange(row)
						}
					}
					if inTxWindow {
						recordSummaryRow(kStr, row)
						if callerKey, ok := wantedLatest[kStr]; ok {
							first[callerKey] = cloneStateDomainChange(row)
							delete(wantedLatest, kStr)
						}
					}
				}
				if len(wantedLatest) == 0 && (ownerBuild == nil || ownerTooLarge) && (reqSummary == nil || reqSummaryAbandoned) {
					return false, nil
				}
				return true, nil
			}

			selected := func(candidate common.Address) bool { return candidate == owner }
			used, err := iterateHistoryOwnerSpans(ctx, view, seq0Value, num, selected, &scratch, visitOwnerRow)
			if err != nil {
				return false, err
			}
			if !used {
				_, err = iteratePersistedStateDomainChangeBlockBorrowedWithScratch(seq0Value, num, &scratch, visitOwnerRow, view)
			}
			if err == nil {
				if digestOK && canCacheOwner {
					if !ownerTooLarge {
						ownerBuild.empty = ownerEmpty
						ownerBuild.minTx, ownerBuild.maxTx = ownerMinTx, ownerMaxTx
						view.hotCache.putOwnerBlock(num, digest, owner, ownerBuild)
						recordCompactBlock(num, digest, digestOK, ownerBuild)
					} else {
						if !skipBlockCache {
							for kStr := range unresolved {
								view.hotCache.putKeyBlock(num, digest, kStr, blockFirstWanted[kStr])
							}
						}
						if !reqSummaryAbandoned && reqSummary != nil {
							if ownerEmpty || (targetTxNum < ownerMinTx && ownerMaxTx <= headTxNum) {
								if reqSummaryBytes+hotTailBlockRefCost > reqSummaryBudget {
									abandonReqSummary()
								} else {
									reqSummary.blocks = append(reqSummary.blocks, hotTailBlockRef{blockNum: num, digest: digest})
									reqSummaryBytes += hotTailBlockRefCost
								}
							} else {
								abandonReqSummary()
							}
						}
					}
				} else {
					abandonReqSummary()
				}
				if len(wantedLatest) == 0 {
					stoppedEarly = true
					return false, nil
				}
				return true, nil
			}
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			if isStateHistorySharedPack(seq0Value) {
				return false, err
			}
			row, legacyErr := decodePersistedStateDomainChange(seq0Value, num, 0)
			if legacyErr != nil {
				return false, err
			}
			abandonReqSummary()
			recordRow(row)
			if len(wantedLatest) == 0 {
				stoppedEarly = true
				return false, nil
			}
			return true, nil
		}

		// Repaired block (seq > 0 present): merge seq0 + repairs for owner without caching.
		abandonReqSummary()
		rowsBySeq := make(map[uint64]*StateDomainChange, len(repairs)+8)
		if len(seq0Value) > 0 {
			selected := func(candidate common.Address) bool { return candidate == owner }
			collectRepairOwner := func(row *StateDomainChange) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if row.Owner == owner {
					rowsBySeq[row.Seq] = cloneStateDomainChange(row)
				}
				return true, nil
			}
			used, err := iterateHistoryOwnerSpans(ctx, view, seq0Value, num, selected, &scratch, collectRepairOwner)
			if err != nil {
				return false, err
			}
			if !used {
				_, err = iteratePersistedStateDomainChangeBlockBorrowedWithScratch(seq0Value, num, &scratch, collectRepairOwner, view)
			}
			if err != nil {
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
				if isStateHistorySharedPack(seq0Value) {
					return false, err
				}
				clear(rowsBySeq)
				row, legacyErr := decodePersistedStateDomainChange(seq0Value, num, 0)
				if legacyErr != nil {
					return false, err
				}
				if row.Owner == owner {
					rowsBySeq[0] = row
				}
			}
		}
		for seq, row := range repairs {
			if row.Owner == owner {
				rowsBySeq[seq] = row
			} else {
				delete(rowsBySeq, seq)
			}
		}
		seqs := make([]uint64, 0, len(rowsBySeq))
		for seq := range rowsBySeq {
			seqs = append(seqs, seq)
		}
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		for _, seq := range seqs {
			recordRow(rowsBySeq[seq])
			if len(wantedLatest) == 0 {
				stoppedEarly = true
				return false, nil
			}
		}
		return len(wantedLatest) > 0, nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !it.Next() {
			break
		}
		key := it.Key()
		if !bytes.HasPrefix(key, stateChangeSetPrefix) || len(key) != len(stateChangeSetPrefix)+16 {
			continue
		}
		num := binary.BigEndian.Uint64(key[len(stateChangeSetPrefix):])
		if num < directFrom {
			continue
		}
		if num > headBlock {
			break
		}
		if haveBlock && num != block {
			cont, err := flushBlock(block)
			if err != nil || !cont {
				return err
			}
			seq0Value = seq0Value[:0]
			clear(repairs)
		}
		block = num
		haveBlock = true
		seq := binary.BigEndian.Uint64(key[len(stateChangeSetPrefix)+8:])
		if seq == 0 {
			seq0Value = append(seq0Value[:0], it.Value()...)
			continue
		}
		row, err := decodePersistedStateDomainChange(it.Value(), num, seq)
		if err != nil {
			return err
		}
		if repairs == nil {
			repairs = make(map[uint64]*StateDomainChange)
		}
		repairs[seq] = row
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := it.Error(); err != nil {
		return err
	}
	if _, err := flushBlock(block); err != nil {
		return err
	}
	if sawLargeOwner && !stoppedEarly && !reqSummaryAbandoned && reqSummary != nil && ctx.Err() == nil {
		view.mu.Lock()
		totalBudget := view.budget
		if totalBudget <= 0 {
			totalBudget = stateHistoryQueryTailBytes
		}
		totalMaxRows := view.maxRows
		if totalMaxRows <= 0 {
			totalMaxRows = stateHistoryQueryTailRows
		}
		existing := view.ownerTailFirst[owner]
		oldBytes, oldRows := 0, 0
		if existing != nil {
			oldBytes, oldRows = existing.bytes, len(existing.byKey)
		}
		canPublish := (existing != nil || len(view.ownerTailFirst)+len(view.entries) < stateHistoryQueryTailOwners) &&
			view.used-oldBytes+reqSummaryBytes <= totalBudget &&
			view.rows-oldRows+len(reqSummary.byKey) <= totalMaxRows
		if canPublish {
			if view.ownerTailFirst == nil {
				view.ownerTailFirst = make(map[common.Address]*hotTailRequestOwnerSummary)
			}
			reqSummary.bytes = reqSummaryBytes
			view.used += reqSummaryBytes - oldBytes
			view.rows += len(reqSummary.byKey) - oldRows
			view.ownerTailFirst[owner] = reqSummary
		}
		view.mu.Unlock()
	}
	return nil
}
