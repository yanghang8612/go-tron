package snapshots

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/metrics"
)

const (
	// DefaultImmutableDecodedBlockCacheBytes bounds immutable decompressed
	// compressedBlockReader pages shared across concurrent archive queries.
	// Sized so DefaultImmutableReadCacheConfig().TotalBudgetBytes() stays below
	// 10% of GOMEMLIMIT=8GiB while holding ~768 hot 256 KiB cold pages (or
	// ~192 legacy 1 MiB cold pages) instead of thrashing a per-reader cache.
	DefaultImmutableDecodedBlockCacheBytes = 192 << 20

	decodedBlockCacheShards = 16
)

var (
	immutableCacheDecodedBlockHits   = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/decoded_blocks/hits", nil)
	immutableCacheDecodedBlockMisses = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/decoded_blocks/misses", nil)
	immutableCacheDecodedBlockBytes  = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/decoded_blocks/bytes", nil)

	nextCompressedBlockReaderID atomic.Uint64

	cbCompressedBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 256<<10)
			return &b
		},
	}
	cbColumnScratchPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, historyRecordColumnColdPageBytes+historyRecordColumnHeader)
			return &b
		},
	}
)

type decodedBlockCacheKey struct {
	readerID uint64
	blockIdx int
}

type decodedBlockCacheEntry struct {
	key   decodedBlockCacheKey
	bytes []byte // immutable once inserted
	size  int
}

type decodedBlockCacheShard struct {
	mu       sync.Mutex
	maxBytes int
	bytes    int
	entries  map[decodedBlockCacheKey]*list.Element
	lru      *list.List
	byReader map[uint64]map[decodedBlockCacheKey]struct{}
}

// compressedBlockSharedCache is a sharded, byte-bounded LRU of immutable
// decompressed blocks shared across concurrent readers on ImmutableReadCache.
type compressedBlockSharedCache struct {
	maxBytes int
	shards   [decodedBlockCacheShards]decodedBlockCacheShard
	total    atomic.Int64
	hits     atomic.Uint64
	misses   atomic.Uint64
	closed   atomic.Bool
}

func newCompressedBlockSharedCache(maxBytes int) *compressedBlockSharedCache {
	if maxBytes <= 0 {
		return nil
	}
	c := &compressedBlockSharedCache{maxBytes: maxBytes}
	perShard := maxBytes / decodedBlockCacheShards
	if perShard < 1<<20 {
		perShard = 1 << 20
	}
	for i := range c.shards {
		c.shards[i] = decodedBlockCacheShard{
			maxBytes: perShard,
			entries:  make(map[decodedBlockCacheKey]*list.Element),
			lru:      list.New(),
			byReader: make(map[uint64]map[decodedBlockCacheKey]struct{}),
		}
	}
	return c
}

func (c *compressedBlockSharedCache) shardFor(key decodedBlockCacheKey) *decodedBlockCacheShard {
	h := key.readerID*0x9e3779b97f4a7c15 ^ uint64(key.blockIdx)*0xbf58476d1ce4e5b9
	return &c.shards[h&(decodedBlockCacheShards-1)]
}

func (c *compressedBlockSharedCache) get(readerID uint64, blockIdx int) ([]byte, bool) {
	if c == nil || readerID == 0 || c.closed.Load() {
		return nil, false
	}
	key := decodedBlockCacheKey{readerID: readerID, blockIdx: blockIdx}
	s := c.shardFor(key)
	s.mu.Lock()
	if elem, ok := s.entries[key]; ok {
		s.lru.MoveToFront(elem)
		b := elem.Value.(*decodedBlockCacheEntry).bytes
		s.mu.Unlock()
		c.hits.Add(1)
		immutableCacheDecodedBlockHits.Inc(1)
		return b, true
	}
	s.mu.Unlock()
	c.misses.Add(1)
	immutableCacheDecodedBlockMisses.Inc(1)
	return nil, false
}

func (c *compressedBlockSharedCache) put(readerID uint64, blockIdx int, data []byte) {
	if c == nil || readerID == 0 || len(data) == 0 || c.closed.Load() {
		return
	}
	key := decodedBlockCacheKey{readerID: readerID, blockIdx: blockIdx}
	s := c.shardFor(key)
	size := len(data)
	if size > s.maxBytes {
		return
	}
	s.mu.Lock()
	if c.closed.Load() {
		s.mu.Unlock()
		return
	}
	if elem, ok := s.entries[key]; ok {
		s.lru.MoveToFront(elem)
		s.mu.Unlock()
		return
	}
	delta := int64(0)
	for s.bytes+size > s.maxBytes && s.lru.Len() > 0 {
		back := s.lru.Back()
		ent := back.Value.(*decodedBlockCacheEntry)
		s.removeElemLocked(back, ent)
		delta -= int64(ent.size)
	}
	ent := &decodedBlockCacheEntry{key: key, bytes: data, size: size}
	elem := s.lru.PushFront(ent)
	s.entries[key] = elem
	s.bytes += size
	delta += int64(size)
	set := s.byReader[readerID]
	if set == nil {
		set = make(map[decodedBlockCacheKey]struct{})
		s.byReader[readerID] = set
	}
	set[key] = struct{}{}
	s.mu.Unlock()
	if delta != 0 {
		cur := c.total.Add(delta)
		immutableCacheDecodedBlockBytes.Update(cur)
	}
}

func (s *decodedBlockCacheShard) removeElemLocked(elem *list.Element, ent *decodedBlockCacheEntry) {
	s.lru.Remove(elem)
	delete(s.entries, ent.key)
	s.bytes -= ent.size
	if set := s.byReader[ent.key.readerID]; set != nil {
		delete(set, ent.key)
		if len(set) == 0 {
			delete(s.byReader, ent.key.readerID)
		}
	}
}

func (c *compressedBlockSharedCache) purgeReader(readerID uint64) {
	if c == nil || readerID == 0 {
		return
	}
	var freed int64
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		if set := s.byReader[readerID]; len(set) > 0 {
			for key := range set {
				if elem, ok := s.entries[key]; ok {
					ent := elem.Value.(*decodedBlockCacheEntry)
					s.lru.Remove(elem)
					delete(s.entries, key)
					s.bytes -= ent.size
					freed += int64(ent.size)
				}
			}
			delete(s.byReader, readerID)
		}
		s.mu.Unlock()
	}
	if freed > 0 {
		cur := c.total.Add(-freed)
		if cur < 0 {
			cur = 0
		}
		immutableCacheDecodedBlockBytes.Update(cur)
	}
}

func (c *compressedBlockSharedCache) close() {
	if c == nil || !c.closed.CompareAndSwap(false, true) {
		return
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		clear(s.entries)
		s.lru.Init()
		clear(s.byReader)
		s.bytes = 0
		s.mu.Unlock()
	}
	c.total.Store(0)
	immutableCacheDecodedBlockBytes.Update(0)
}

func (c *compressedBlockSharedCache) stats() (hits, misses uint64, bytes int) {
	if c == nil {
		return 0, 0, 0
	}
	b := c.total.Load()
	if b < 0 {
		b = 0
	}
	return c.hits.Load(), c.misses.Load(), int(b)
}

type coldHydrateMinTxContextKey struct{}

// WithColdHydrateMinTxNum annotates ctx with the lowest TxNum that can appear
// in the hot history tier. Cold segments with ToTxNum < minTxNum cannot overlap
// hot history, so FirstStateDomainChanges can skip per-record StateTxRange
// BlockNum/BlockHash hydration (saving ~25-30% CPU and 2-slot cache thrash).
func WithColdHydrateMinTxNum(ctx context.Context, minTxNum uint64) context.Context {
	if minTxNum == 0 {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, coldHydrateMinTxContextKey{}, minTxNum)
}

func coldHydrateMinTxNum(ctx context.Context) uint64 {
	if ctx == nil {
		return 0
	}
	v, _ := ctx.Value(coldHydrateMinTxContextKey{}).(uint64)
	return v
}
