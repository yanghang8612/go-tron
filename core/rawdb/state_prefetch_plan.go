package rawdb

import (
	"bytes"
	"fmt"
	"hash/maphash"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	statePrefetchKeySlabSize      = 16 << 10
	statePrefetchMaxPooledSlabs   = 8
	statePrefetchMaxPooledEntries = 8192
)

var (
	statePrefetchHashSeed = maphash.MakeSeed()
	statePrefetchPlanPool = sync.Pool{
		New: func() any {
			return &StatePrefetchPlan{pooled: true}
		},
	}
)

// StatePrefetchPlan is a bounded, deduplicated set of flat-state point reads.
// Physical key construction stays in rawdb. IDs are stable even though the
// storage engine may visit rows in physical key order. A rejected Add returns
// -1. Values passed to Execute's callback are read-only and callback-scoped.
type StatePrefetchPlan struct {
	keys     [][]byte
	kv       []bool
	hashes   []uint64
	buckets  []int32
	keySlabs [][]byte
	slabIdx  int
	slabOff  int
	limit    int
	pooled   bool
}

func NewStatePrefetchPlan(limit int) *StatePrefetchPlan {
	if limit < 0 {
		limit = 0
	}
	return &StatePrefetchPlan{limit: limit}
}

// AcquireStatePrefetchPlan borrows a reusable plan sized for limit entries.
// Callers must invoke Release after Execute completes.
func AcquireStatePrefetchPlan(limit int) *StatePrefetchPlan {
	if limit < 0 {
		limit = 0
	}
	p := statePrefetchPlanPool.Get().(*StatePrefetchPlan)
	p.limit = limit
	p.keys = p.keys[:0]
	p.kv = p.kv[:0]
	p.hashes = p.hashes[:0]
	clear(p.buckets)
	p.slabIdx = 0
	p.slabOff = 0
	p.pooled = true
	return p
}

// Release resets and returns a pooled plan for reuse.
func (p *StatePrefetchPlan) Release() {
	if p == nil || !p.pooled {
		return
	}
	if cap(p.keys) > statePrefetchMaxPooledEntries || cap(p.buckets) > statePrefetchMaxPooledEntries*2 {
		return
	}
	clear(p.keys[:cap(p.keys)])
	clear(p.buckets)
	if len(p.keySlabs) > statePrefetchMaxPooledSlabs {
		clear(p.keySlabs[statePrefetchMaxPooledSlabs:])
		p.keySlabs = p.keySlabs[:statePrefetchMaxPooledSlabs]
	}
	p.keys = p.keys[:0]
	p.kv = p.kv[:0]
	p.hashes = p.hashes[:0]
	p.slabIdx = 0
	p.slabOff = 0
	p.limit = 0
	statePrefetchPlanPool.Put(p)
}

func (p *StatePrefetchPlan) growBuckets() {
	newCap := len(p.buckets) * 2
	if newCap < 32 {
		newCap = 32
	}
	if cap(p.buckets) >= newCap {
		p.buckets = p.buckets[:newCap]
		clear(p.buckets)
	} else {
		p.buckets = make([]int32, newCap)
	}
	mask := uint64(newCap - 1)
	for id, h := range p.hashes {
		pos := h & mask
		for p.buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
		p.buckets[pos] = int32(id + 1)
	}
}

func (p *StatePrefetchPlan) storeKey(key []byte) []byte {
	n := len(key)
	if n == 0 {
		return []byte{}
	}
	if n > statePrefetchKeySlabSize {
		return bytes.Clone(key)
	}
	for p.slabIdx < len(p.keySlabs) {
		slab := p.keySlabs[p.slabIdx]
		if len(slab)-p.slabOff >= n {
			start := p.slabOff
			p.slabOff += n
			copy(slab[start:p.slabOff], key)
			return slab[start:p.slabOff:p.slabOff]
		}
		p.slabIdx++
		p.slabOff = 0
	}
	slab := make([]byte, statePrefetchKeySlabSize)
	p.keySlabs = append(p.keySlabs, slab)
	p.slabIdx = len(p.keySlabs) - 1
	p.slabOff = n
	copy(slab[:n], key)
	return slab[:n:n]
}

func (p *StatePrefetchPlan) add(key []byte, kv bool) int {
	h := maphash.Bytes(statePrefetchHashSeed, key)
	if len(p.keys) > 0 && len(p.buckets) > 0 {
		mask := uint64(len(p.buckets) - 1)
		pos := h & mask
		for {
			entry := p.buckets[pos]
			if entry == 0 {
				break
			}
			idx := int(entry - 1)
			if p.hashes[idx] == h && bytes.Equal(p.keys[idx], key) {
				return idx
			}
			pos = (pos + 1) & mask
		}
	}
	if len(p.keys) >= p.limit {
		return -1
	}
	if len(p.buckets) == 0 || (len(p.keys)+1)*2 > len(p.buckets) {
		p.growBuckets()
	}
	id := len(p.keys)
	owned := p.storeKey(key)
	p.keys = append(p.keys, owned)
	p.kv = append(p.kv, kv)
	p.hashes = append(p.hashes, h)
	mask := uint64(len(p.buckets) - 1)
	pos := h & mask
	for p.buckets[pos] != 0 {
		pos = (pos + 1) & mask
	}
	p.buckets[pos] = int32(id + 1)
	return id
}

func (p *StatePrefetchPlan) AddAccount(owner common.Address) int {
	var buf [64]byte
	return p.add(appendStateAccountLatestKey(buf[:0], owner), false)
}

func (p *StatePrefetchPlan) AddKVGeneration(owner common.Address) int {
	var buf [64]byte
	return p.add(appendStateKVGenerationKey(buf[:0], owner), false)
}

func (p *StatePrefetchPlan) AddKV(owner common.Address, generation uint64, domain kvdomains.KVDomain, key []byte) int {
	var stackBuf [128]byte
	need := len(stateKVLatestPrefix) + common.AccountIDLength + 10 + len(key)
	var dst []byte
	if need <= len(stackBuf) {
		dst = stackBuf[:0]
	} else {
		dst = make([]byte, 0, need)
	}
	return p.add(appendStateKVLatestKey(dst, owner, generation, domain, key), true)
}

func (p *StatePrefetchPlan) AddCode(hash common.Hash) int {
	if hash == (common.Hash{}) {
		return -1
	}
	var buf [64]byte
	return p.add(appendStateCodeKey(buf[:0], hash), false)
}

// IsStatePrefetchKey recognizes the physical key shapes produced by the plan.
func IsStatePrefetchKey(key []byte) bool {
	return len(key) == len(stateAccountLatestPrefix)+common.AccountIDLength && bytes.HasPrefix(key, stateAccountLatestPrefix) ||
		len(key) == len(stateKVGenerationPrefix)+common.AccountIDLength && bytes.HasPrefix(key, stateKVGenerationPrefix) ||
		len(key) >= len(stateKVLatestPrefix)+common.AccountIDLength+8+2 && bytes.HasPrefix(key, stateKVLatestPrefix) ||
		len(key) == len(stateCodePrefix)+common.HashLength && bytes.HasPrefix(key, stateCodePrefix)
}

func (p *StatePrefetchPlan) Execute(db ethdb.KeyValueReader, visit func(int, []byte, bool, error) error) error {
	decode := func(id int, value []byte, present bool, err error) error {
		if err == nil && present && p.kv[id] {
			value, err = decodeStateKVLatestValueNoCopy(value)
			if err != nil {
				present = false
				err = fmt.Errorf("state prefetch row %d: %w", id, err)
			}
		}
		return visit(id, value, present, err)
	}
	if batch, ok := db.(pointread.BatchPrefetcher); ok {
		return batch.PrefetchBatch(p.keys, decode)
	}
	for id, key := range p.keys {
		value, present, err := prefetchStatePresentNoCopy(db, key, "state prefetch")
		if err := decode(id, value, present, err); err != nil {
			return err
		}
	}
	return nil
}
