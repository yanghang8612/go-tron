package state

import (
	"bytes"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
)

const (
	// DefaultStateCodeCacheSizeBytes is deliberately smaller than the state and
	// Pebble caches. Contract bytecode is immutable and content-addressed, so a
	// modest cache is enough to retain the repeatedly executed working set.
	DefaultStateCodeCacheSizeBytes = 64 * 1024 * 1024

	// codeCacheEntryOverhead charges the cache for the hash, map bucket and
	// allocation headers in addition to the bytecode payload. Go's map bucket
	// layout is implementation-specific; this conservative charge keeps the
	// configured limit meaningful rather than treating metadata as free.
	codeCacheEntryOverhead = 128
)

var (
	stateCodeCacheHitCounter    = metrics.NewRegisteredCounter("state/code_cache/hits", nil)
	stateCodeCacheMissCounter   = metrics.NewRegisteredCounter("state/code_cache/misses", nil)
	stateCodeCacheAdmitCounter  = metrics.NewRegisteredCounter("state/code_cache/admissions", nil)
	stateCodeCacheEvictCounter  = metrics.NewRegisteredCounter("state/code_cache/evictions", nil)
	stateCodeCacheRejectCounter = metrics.NewRegisteredCounter("state/code_cache/hash_rejections", nil)
	stateCodeCacheBytesGauge    = metrics.NewRegisteredGauge("state/code_cache/bytes", nil)
	stateCodeCacheBytesTotal    atomic.Int64
)

// stateCodeCache is owned by one Database. Keeping it at this layer lets all
// short-lived StateDB execution views for that database share successfully
// loaded code without allowing entries to leak into another chain/database.
//
// Values stored in the cache are never returned directly by get (which clones
// the immutable canonical bytes so callers cannot mutate a shared slice or
// poison the cache). Misses and read errors are never cached.
//
// Internally the cache uses a two-generation (hot/warm) layout guarded by an
// RWMutex: hot-generation hits acquire only RLock with zero mutations so
// concurrent RPC handlers and parallel workers scale linearly on hot contracts,
// while warm-generation hits promote into hot under Lock.
type stateCodeCache struct {
	mu          sync.RWMutex
	maxBytes    int64
	hotMaxBytes int64
	bytes       int64
	hotBytes    int64
	warmBytes   int64
	hot         map[tcommon.Hash]stateCodeCacheEntry
	warm        map[tcommon.Hash]stateCodeCacheEntry
	closed      bool
}

type stateCodeCacheEntry struct {
	code   []byte
	charge int64
}

func newStateCodeCache(maxBytes int) *stateCodeCache {
	if maxBytes <= 0 {
		return nil
	}
	hotMax := int64(maxBytes) / 2
	if hotMax < 1 {
		hotMax = 1
	}
	return &stateCodeCache{
		maxBytes:    int64(maxBytes),
		hotMaxBytes: hotMax,
		hot:         make(map[tcommon.Hash]stateCodeCacheEntry),
	}
}

func (c *stateCodeCache) entryCountLocked() int {
	return len(c.hot) + len(c.warm)
}

func (c *stateCodeCache) hasEntryLocked(hash tcommon.Hash) bool {
	if _, ok := c.hot[hash]; ok {
		return true
	}
	_, ok := c.warm[hash]
	return ok
}

func (c *stateCodeCache) rotateLocked() (evicted, released int64) {
	evicted = int64(len(c.warm))
	released = c.warmBytes
	c.warm = c.hot
	c.warmBytes = c.hotBytes
	c.hot = make(map[tcommon.Hash]stateCodeCacheEntry)
	c.hotBytes = 0
	c.bytes -= released
	return evicted, released
}

func (c *stateCodeCache) makeRoomLocked(charge int64) (evicted, released int64) {
	if c.hotBytes > 0 && c.hotBytes+charge > c.hotMaxBytes {
		e, r := c.rotateLocked()
		evicted += e
		released += r
	}
	if c.bytes+charge > c.maxBytes {
		if len(c.warm) > 0 {
			evicted += int64(len(c.warm))
			released += c.warmBytes
			c.bytes -= c.warmBytes
			c.warm = nil
			c.warmBytes = 0
		}
		if c.bytes+charge > c.maxBytes && len(c.hot) > 0 {
			evicted += int64(len(c.hot))
			released += c.hotBytes
			c.bytes -= c.hotBytes
			c.hot = make(map[tcommon.Hash]stateCodeCacheEntry)
			c.hotBytes = 0
		}
	}
	return evicted, released
}

func (c *stateCodeCache) promoteLocked(hash tcommon.Hash) (evicted, released int64) {
	entry, ok := c.warm[hash]
	if !ok {
		return 0, 0
	}
	delete(c.warm, hash)
	c.warmBytes -= entry.charge
	c.bytes -= entry.charge
	evicted, released = c.makeRoomLocked(entry.charge)
	if c.hot == nil {
		c.hot = make(map[tcommon.Hash]stateCodeCacheEntry)
	}
	c.hot[hash] = entry
	c.hotBytes += entry.charge
	c.bytes += entry.charge
	if released != 0 {
		updateStateCodeCacheBytes(-released)
	}
	return evicted, released
}

func (c *stateCodeCache) promote(hash tcommon.Hash) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if _, ok := c.hot[hash]; ok {
		c.mu.Unlock()
		return
	}
	evicted, _ := c.promoteLocked(hash)
	c.mu.Unlock()
	if evicted != 0 {
		stateCodeCacheEvictCounter.Inc(evicted)
	}
}

func (c *stateCodeCache) lookup(hash tcommon.Hash) (canonical []byte, hit bool, closed bool) {
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return nil, false, true
	}
	if entry, ok := c.hot[hash]; ok {
		canonical = entry.code
		c.mu.RUnlock()
		return canonical, true, false
	}
	if entry, ok := c.warm[hash]; ok {
		canonical = entry.code
		c.mu.RUnlock()
		c.promote(hash)
		return canonical, true, false
	}
	c.mu.RUnlock()
	return nil, false, false
}

func (c *stateCodeCache) get(hash tcommon.Hash) ([]byte, bool) {
	if c == nil || hash == (tcommon.Hash{}) {
		return nil, false
	}
	canonical, hit, closed := c.lookup(hash)
	if closed {
		return nil, false
	}
	if !hit {
		stateCodeCacheMissCounter.Inc(1)
		return nil, false
	}
	code := append([]byte(nil), canonical...)
	stateCodeCacheHitCounter.Inc(1)
	return code, true
}

// getReadOnly returns the cache's immutable hash-verified bytecode slice
// capped to its exact length. Callers MUST treat the returned bytes as strictly
// read-only (execution/verification paths only); public StateDB.GetCode retains
// defensive cloning via get.
func (c *stateCodeCache) getReadOnly(hash tcommon.Hash) ([]byte, bool) {
	if c == nil || hash == (tcommon.Hash{}) {
		return nil, false
	}
	canonical, hit, closed := c.lookup(hash)
	if closed {
		return nil, false
	}
	if !hit {
		stateCodeCacheMissCounter.Inc(1)
		return nil, false
	}
	stateCodeCacheHitCounter.Inc(1)
	return canonical[:len(canonical):len(canonical)], true
}

// matches verifies an object-owned slice against the cache's private, already
// hash-verified bytes. Comparing every byte preserves strict corruption
// detection even when a caller has mutated a previously returned object slice.
// No cache-owned slice escapes, and eviction/close never mutate its backing.
func (c *stateCodeCache) matches(hash tcommon.Hash, code []byte) bool {
	if c == nil || hash == (tcommon.Hash{}) || len(code) == 0 {
		return false
	}
	canonical, hit, _ := c.lookup(hash)
	if !hit {
		return false
	}
	return bytes.Equal(code, canonical)
}

// admit retains only non-empty positive results whose bytes match their
// content-addressed key. A malformed durable/cold row keeps its pre-existing
// read behavior, but is not allowed to poison later reads through the cache.
func (c *stateCodeCache) admit(hash tcommon.Hash, code []byte) bool {
	return c.admitWithContext(hash, code, stateCodeDiagnosticContext{source: "cache_admission"})
}

func (c *stateCodeCache) admitWithContext(hash tcommon.Hash, code []byte, diagnostic stateCodeDiagnosticContext) bool {
	if c == nil || hash == (tcommon.Hash{}) || len(code) == 0 {
		return false
	}
	if actual := tcommon.Keccak256(code); actual != hash {
		stateCodeCacheRejectCounter.Inc(1)
		diagnostic.report(hash, actual, len(code))
		return false
	}
	return c.admitVerified(hash, code)
}

// admitVerified retains code after the caller has already checked its
// content-addressed hash. Strict state reads use this path so verification and
// cache admission never hash the same bytecode twice.
func (c *stateCodeCache) admitVerified(hash tcommon.Hash, code []byte) bool {
	if c == nil || hash == (tcommon.Hash{}) || len(code) == 0 {
		return false
	}
	charge := int64(len(code)) + codeCacheEntryOverhead
	if charge > c.maxBytes {
		return false
	}
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return false
	}
	if _, ok := c.hot[hash]; ok {
		c.mu.RUnlock()
		return false
	}
	_, inWarm := c.warm[hash]
	c.mu.RUnlock()
	if inWarm {
		c.promote(hash)
		return false
	}
	// Object hits normally already reside in the cache. Copy only on a miss,
	// outside the mutex, then recheck for concurrent admission or close.
	owned := append([]byte(nil), code...)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	if _, ok := c.hot[hash]; ok {
		c.mu.Unlock()
		return false
	}
	if _, ok := c.warm[hash]; ok {
		evicted, _ := c.promoteLocked(hash)
		c.mu.Unlock()
		if evicted != 0 {
			stateCodeCacheEvictCounter.Inc(evicted)
		}
		return false
	}
	evicted, released := c.makeRoomLocked(charge)
	if c.hot == nil {
		c.hot = make(map[tcommon.Hash]stateCodeCacheEntry)
	}
	c.hot[hash] = stateCodeCacheEntry{code: owned, charge: charge}
	c.hotBytes += charge
	c.bytes += charge
	if delta := charge - released; delta != 0 {
		updateStateCodeCacheBytes(delta)
	}
	c.mu.Unlock()
	stateCodeCacheAdmitCounter.Inc(1)
	if evicted != 0 {
		stateCodeCacheEvictCounter.Inc(evicted)
	}
	return true
}

func (c *stateCodeCache) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	released := c.bytes
	c.bytes = 0
	c.hotBytes = 0
	c.warmBytes = 0
	clear(c.hot)
	clear(c.warm)
	c.hot = nil
	c.warm = nil
	c.mu.Unlock()
	if released != 0 {
		updateStateCodeCacheBytes(-released)
	}
}

func updateStateCodeCacheBytes(delta int64) {
	total := stateCodeCacheBytesTotal.Add(delta)
	stateCodeCacheBytesGauge.Update(total)
}
