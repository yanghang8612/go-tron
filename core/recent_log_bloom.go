package core

import (
	"sync"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	recentLogBloomCacheSlots = 4096 // 4096 blocks * 256 bytes = 1 MiB RAM
	recentLogBloomBytes      = 256  // 2048 bits matching rawdb.SectionBloomBitIndexes
)

type recentLogBloomEntry struct {
	blockNum   uint64
	blockHash  tcommon.Hash
	epoch      uint64
	solidified bool
	valid      bool
	bloom      [recentLogBloomBytes]byte
}

// recentLogBloomCache is a bounded 1 MiB in-memory per-block bloom ring for
// recent hot blocks whose 4096-block section bloom has not been persisted yet.
// Entries are keyed by both blockNum and canonical blockHash so reorgs can
// never match a stale bloom.
type recentLogBloomCache struct {
	mu      sync.RWMutex
	entries [recentLogBloomCacheSlots]recentLogBloomEntry
	epoch   uint64
}

func (c *recentLogBloomCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.epoch++
	clear(c.entries[:])
	c.mu.Unlock()
}

func (c *recentLogBloomCache) record(blockNum uint64, blockHash tcommon.Hash, solidified bool, infos []*corepb.TransactionInfo) {
	if c == nil || blockHash == (tcommon.Hash{}) {
		return
	}
	c.mu.RLock()
	epoch := c.epoch
	c.mu.RUnlock()
	var bloom [recentLogBloomBytes]byte
	addItem := func(item []byte) {
		if len(item) == 0 {
			return
		}
		bits := rawdb.SectionBloomBitIndexes(item)
		for _, bit := range bits {
			bloom[bit>>3] |= 1 << (bit & 7)
		}
	}
	for _, info := range infos {
		if info == nil {
			continue
		}
		for _, l := range info.Log {
			if l == nil {
				continue
			}
			var addr [20]byte
			data := l.Address
			if len(data) > len(addr) {
				data = data[len(data)-len(addr):]
			}
			copy(addr[len(addr)-len(data):], data)
			addItem(addr[:])
			for _, topic := range l.Topics {
				h := tcommon.BytesToHash(topic)
				addItem(h[:])
			}
		}
	}
	slot := blockNum & (recentLogBloomCacheSlots - 1)
	c.mu.Lock()
	if epoch != c.epoch {
		c.mu.Unlock()
		return
	}
	c.entries[slot] = recentLogBloomEntry{
		epoch:      epoch,
		blockNum:   blockNum,
		blockHash:  blockHash,
		solidified: solidified,
		valid:      true,
		bloom:      bloom,
	}
	c.mu.Unlock()
}

func bloomMatchesGroups(bloom *[recentLogBloomBytes]byte, groups [][][3]uint64) bool {
	for _, group := range groups {
		matched := false
		for _, bits := range group {
			if (bloom[bits[0]>>3]&(1<<(bits[0]&7))) != 0 &&
				(bloom[bits[1]>>3]&(1<<(bits[1]&7))) != 0 &&
				(bloom[bits[2]>>3]&(1<<(bits[2]&7))) != 0 {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// mayContainSolidified checks a cached finalized block without hitting the DB.
// Returns (mayMatch, known). Only matches entries recorded as solidified.
func (c *recentLogBloomCache) mayContainSolidified(blockNum uint64, groups [][][3]uint64, canonical ...tcommon.Hash) (bool, bool) {
	if c == nil || len(groups) == 0 {
		return true, false
	}
	slot := blockNum & (recentLogBloomCacheSlots - 1)
	c.mu.RLock()
	ent := c.entries[slot]
	epoch := c.epoch
	c.mu.RUnlock()
	if ent.epoch != epoch || (len(canonical) > 0 && canonical[0] != ent.blockHash) || !ent.valid || !ent.solidified || ent.blockNum != blockNum {
		return true, false
	}
	return bloomMatchesGroups(&ent.bloom, groups), true
}

// hasBlock reports whether the ring slot currently holds an entry for blockNum.
func (c *recentLogBloomCache) hasBlock(blockNum uint64) bool {
	if c == nil {
		return false
	}
	slot := blockNum & (recentLogBloomCacheSlots - 1)
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	return ent.valid && ent.blockNum == blockNum
}

// mayContain returns (mayMatch, known). When known is false, callers must fall
// back to reading the block.
func (c *recentLogBloomCache) mayContain(blockNum uint64, blockHash tcommon.Hash, groups [][][3]uint64) (bool, bool) {
	if c == nil || len(groups) == 0 || blockHash == (tcommon.Hash{}) {
		return true, false
	}
	slot := blockNum & (recentLogBloomCacheSlots - 1)
	c.mu.RLock()
	ent := c.entries[slot]
	c.mu.RUnlock()
	if !ent.valid || ent.blockNum != blockNum || ent.blockHash != blockHash {
		return true, false
	}
	return bloomMatchesGroups(&ent.bloom, groups), true
}

func buildLogFilterBloomGroups(filter jsonrpc.LogFilter) [][][3]uint64 {
	groups := make([][][3]uint64, 0, 1+len(filter.Topics))
	if len(filter.Addresses) != 0 {
		group := make([][3]uint64, 0, len(filter.Addresses))
		for _, addr := range filter.Addresses {
			addrBytes := addr.Bytes()
			if len(addrBytes) > 20 {
				addrBytes = addrBytes[len(addrBytes)-20:]
			}
			group = append(group, rawdb.SectionBloomBitIndexes(addrBytes))
		}
		groups = append(groups, group)
	}
	for _, requiredTopics := range filter.Topics {
		if len(requiredTopics) == 0 {
			continue
		}
		group := make([][3]uint64, 0, len(requiredTopics))
		for _, topic := range requiredTopics {
			group = append(group, rawdb.SectionBloomBitIndexes(topic[:]))
		}
		groups = append(groups, group)
	}
	return groups
}
