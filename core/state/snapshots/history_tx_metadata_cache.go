package snapshots

import (
	"bytes"
	"sync"
)

const historyTxDirectoryCacheBytes = 64 << 20
const historyTxRunCacheBytes = 32 << 20
const historyTxMetadataBytes = historyTxDirectoryCacheBytes
const historyTxScratchBytes = 16 << 20
const historyTxScratchCount = 32
const historyTxScratchMaxBuffer = 1 << 20

// Keys select a candidate parse; exact equality with the CURRENT complete
// bytes authenticates reuse. CRC collisions only cause misses. Include every
// external bound used by the corresponding successful parser.
type historyTxDirectoryKey struct {
	footer            [64]byte
	records, from, to uint64
}
type historyTxRunKey struct {
	entry                      [32]byte
	index, records, to, nextTx uint64
}

// Values are immutable after publication. No reader, context or mutable table
// state survives through this cache. FIFO and map metadata have a separate
// entry bound; bytes accounts for raw bytes plus parsed backing arrays.
type historyTxMetadataValue[V any] struct {
	raw  []byte
	rows []V
}

type historyTxMetadataCache[K comparable, V any] struct {
	mu                             sync.RWMutex
	values                         map[K]historyTxMetadataValue[V]
	fifo                           []K
	next, bytes                    int
	maxBytes, maxEntries, rowBytes int
	onBytesChanged                 func(int)
}

var sharedHistoryTxDirectories = &historyTxMetadataCache[historyTxDirectoryKey, historyTxPage]{
	maxBytes:       historyTxDirectoryCacheBytes,
	maxEntries:     4096,
	rowBytes:       32,
	onBytesChanged: func(b int) { heapCacheTxDirectoryGauge.Update(int64(b)) },
}
var sharedHistoryTxRuns = &historyTxMetadataCache[historyTxRunKey, historyTxRun]{
	maxBytes:       historyTxRunCacheBytes,
	maxEntries:     8192,
	rowBytes:       16,
	onBytesChanged: func(b int) { heapCacheTxRunGauge.Update(int64(b)) },
}

func (c *historyTxMetadataCache[K, V]) get(key K, current []byte) ([]V, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	v, ok := c.values[key]
	c.mu.RUnlock()
	if !ok || !bytes.Equal(v.raw, current) {
		return nil, false
	}
	return v.rows, true
}

// put copies the checked raw bytes and takes ownership of a freshly validated
// exact-capacity array. Neither parser nor callers modify published entries.
func (c *historyTxMetadataCache[K, V]) put(key K, raw []byte, value []V) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxBytes <= 0 || c.maxEntries <= 0 || c.rowBytes <= 0 {
		return
	}
	cost := len(raw) + cap(value)*c.rowBytes
	if cost > c.maxBytes {
		return
	}
	if _, ok := c.values[key]; ok {
		return
	}
	if c.values == nil {
		c.values = make(map[K]historyTxMetadataValue[V])
		c.fifo = make([]K, c.maxEntries)
	}
	// Remove the oldest live entries. The compact ring never grows beyond the
	// entry limit and never retains evicted keys in a growing prefix.
	for len(c.values) > 0 && (c.bytes+cost > c.maxBytes || len(c.values) >= c.maxEntries) {
		old := c.fifo[c.next]
		oldValue := c.values[old]
		c.bytes -= len(oldValue.raw) + cap(oldValue.rows)*c.rowBytes
		delete(c.values, old)
		var zero K
		c.fifo[c.next] = zero
		c.next = (c.next + 1) % len(c.fifo)
	}
	at := (c.next + len(c.values)) % len(c.fifo)
	c.fifo[at] = key
	owned := make([]byte, len(raw))
	copy(owned, raw)
	c.values[key] = historyTxMetadataValue[V]{raw: owned, rows: value}
	c.bytes += cost
	if c.onBytesChanged != nil {
		c.onBytesChanged(c.bytes)
	}
}

func (c *historyTxMetadataCache[K, V]) resize(maxBytes, maxEntries int) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maxBytes = maxBytes
	c.maxEntries = maxEntries
	if maxBytes <= 0 || maxEntries <= 0 {
		c.values = nil
		c.fifo = nil
		c.next = 0
		c.bytes = 0
		if c.onBytesChanged != nil {
			c.onBytesChanged(0)
		}
		return
	}
	if len(c.values) == 0 {
		if len(c.fifo) != 0 && len(c.fifo) != maxEntries {
			c.fifo = make([]K, maxEntries)
			c.next = 0
		}
		if c.onBytesChanged != nil {
			c.onBytesChanged(c.bytes)
		}
		return
	}
	for len(c.values) > 0 && (c.bytes > maxBytes || len(c.values) > maxEntries) {
		old := c.fifo[c.next]
		oldValue := c.values[old]
		c.bytes -= len(oldValue.raw) + cap(oldValue.rows)*c.rowBytes
		delete(c.values, old)
		var zero K
		c.fifo[c.next] = zero
		c.next = (c.next + 1) % len(c.fifo)
	}
	if len(c.fifo) != maxEntries {
		newFifo := make([]K, maxEntries)
		count := len(c.values)
		for i := 0; i < count; i++ {
			newFifo[i] = c.fifo[(c.next+i)%len(c.fifo)]
		}
		c.fifo = newFifo
		c.next = 0
	}
	if c.onBytesChanged != nil {
		c.onBytesChanged(c.bytes)
	}
}

type historyTxScratchPool struct {
	mu       sync.Mutex
	idle     [][]byte
	bytes    int
	maxBytes int
	maxCount int
}

var sharedHistoryTxScratch historyTxScratchPool

func (p *historyTxScratchPool) limitsLocked() (int, int) {
	maxBytes := p.maxBytes
	if maxBytes <= 0 {
		maxBytes = historyTxScratchBytes
	}
	maxCount := p.maxCount
	if maxCount <= 0 {
		maxCount = historyTxScratchCount
	}
	return maxBytes, maxCount
}

func (p *historyTxScratchPool) resize(maxBytes, maxCount int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.maxBytes = maxBytes
	p.maxCount = maxCount
	limBytes, limCount := p.limitsLocked()
	for len(p.idle) > 0 && (len(p.idle) > limCount || p.bytes > limBytes) {
		last := len(p.idle) - 1
		p.bytes -= cap(p.idle[last])
		p.idle[last] = nil
		p.idle = p.idle[:last]
	}
	heapCacheTxScratchGauge.Update(int64(p.bytes))
}

func (p *historyTxScratchPool) take(n int) []byte {
	if n == 0 {
		return nil
	}
	p.mu.Lock()
	for i, b := range p.idle {
		if cap(b) >= n {
			last := len(p.idle) - 1
			p.idle[i] = p.idle[last]
			p.idle[last] = nil
			p.idle = p.idle[:last]
			p.bytes -= cap(b)
			heapCacheTxScratchGauge.Update(int64(p.bytes))
			p.mu.Unlock()
			return b[:n]
		}
	}
	p.mu.Unlock()
	return make([]byte, n)
}
func (p *historyTxScratchPool) release(b []byte) {
	if cap(b) == 0 || cap(b) > historyTxScratchMaxBuffer {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	limBytes, limCount := p.limitsLocked()
	if len(p.idle) < limCount && p.bytes+cap(b) <= limBytes {
		p.idle = append(p.idle, b)
		p.bytes += cap(b)
		heapCacheTxScratchGauge.Update(int64(p.bytes))
	}
}
