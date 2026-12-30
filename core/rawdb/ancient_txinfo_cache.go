package rawdb

import (
	"container/list"
	"sync"

	"github.com/cespare/xxhash/v2"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	ancientTxInfoCacheMaxBlocks = 64
	ancientTxInfoCacheMaxBytes  = 16 << 20 // 16 MiB
)

type ancientTxInfoCacheKey struct {
	blockNum uint64
	dataHash uint64
	dataLen  int
}

type ancientTxInfoCacheEntry struct {
	key                ancientTxInfoCacheKey
	infos              []*corepb.TransactionInfo // immutable after publication; always cloned on read
	bytes              int
	validated          bool
	validatedBlockHash common.Hash
}

// ancientTxInfoCache caches hydrated immutable ancient block TransactionInfos
// keyed by (blockNum, xxhash64(rawAncientBytes), len(rawAncientBytes)) so
// repeated single-tx or block-receipt reads on frozen blocks avoid reopening
// cold event-log segments and re-unmarshaling entire TransactionRet payloads.
type ancientTxInfoCache struct {
	mu        sync.Mutex
	entries   map[ancientTxInfoCacheKey]*list.Element
	lru       *list.List
	usedBytes int
}

func makeAncientTxInfoCacheKey(blockNum uint64, raw []byte) ancientTxInfoCacheKey {
	return ancientTxInfoCacheKey{
		blockNum: blockNum,
		dataHash: xxhash.Sum64(raw),
		dataLen:  len(raw),
	}
}

func (c *ancientTxInfoCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.entries = nil
	c.lru = nil
	c.usedBytes = 0
	c.mu.Unlock()
}

func (c *ancientTxInfoCache) get(key ancientTxInfoCacheKey) ([]*corepb.TransactionInfo, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	if c.entries == nil {
		c.mu.Unlock()
		return nil, false
	}
	elem, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		return nil, false
	}
	c.lru.MoveToFront(elem)
	src := elem.Value.(*ancientTxInfoCacheEntry).infos
	c.mu.Unlock()
	return cloneTransactionInfos(src), true
}

func (c *ancientTxInfoCache) getAt(key ancientTxInfoCacheKey, txIndex int, block *types.Block) (*corepb.TransactionInfo, int, bool, error) {
	if c == nil {
		return nil, 0, false, nil
	}
	c.mu.Lock()
	if c.entries == nil {
		c.mu.Unlock()
		return nil, 0, false, nil
	}
	elem, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		return nil, 0, false, nil
	}
	c.lru.MoveToFront(elem)
	ent := elem.Value.(*ancientTxInfoCacheEntry)
	src := ent.infos
	validated := ent.validated
	validatedHash := ent.validatedBlockHash
	c.mu.Unlock()
	// The by-number reader can populate the cache without a block. Validate the
	// complete cached collection against the current body before trusting any
	// positional hit so sibling corruption detection never depends on cache state.
	blockHash := block.Hash()
	if !validated || validatedHash != blockHash {
		if err := ValidateTransactionInfosForBlock(key.blockNum, block.Transactions(), src, "read transaction info"); err != nil {
			return nil, 0, true, err
		}
		c.mu.Lock()
		if cur, ok := c.entries[key]; ok && cur.Value.(*ancientTxInfoCacheEntry) == ent {
			ent.validated = true
			ent.validatedBlockHash = blockHash
		}
		c.mu.Unlock()
	}
	n := len(src)
	var item *corepb.TransactionInfo
	if txIndex >= 0 && txIndex < n && src[txIndex] != nil {
		item = proto.Clone(src[txIndex]).(*corepb.TransactionInfo)
	}
	return item, n, true, nil
}

func (c *ancientTxInfoCache) put(key ancientTxInfoCacheKey, infos []*corepb.TransactionInfo) {
	c.putEntry(key, infos, false, common.Hash{})
}

func (c *ancientTxInfoCache) putValidated(key ancientTxInfoCacheKey, infos []*corepb.TransactionInfo, blockHash common.Hash) {
	c.putEntry(key, infos, true, blockHash)
}

func (c *ancientTxInfoCache) putEntry(key ancientTxInfoCacheKey, infos []*corepb.TransactionInfo, validated bool, blockHash common.Hash) {
	if c == nil || len(infos) == 0 {
		return
	}
	cloned := cloneTransactionInfos(infos)
	estBytes := estimateTransactionInfosBytes(cloned)
	if estBytes > ancientTxInfoCacheMaxBytes/2 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[ancientTxInfoCacheKey]*list.Element, ancientTxInfoCacheMaxBlocks)
		c.lru = list.New()
	}
	if elem, ok := c.entries[key]; ok {
		old := elem.Value.(*ancientTxInfoCacheEntry)
		c.usedBytes -= old.bytes
		old.infos = cloned
		old.bytes = estBytes
		old.validated = validated
		old.validatedBlockHash = blockHash
		c.usedBytes += estBytes
		c.lru.MoveToFront(elem)
	} else {
		ent := &ancientTxInfoCacheEntry{
			key:                key,
			infos:              cloned,
			bytes:              estBytes,
			validated:          validated,
			validatedBlockHash: blockHash,
		}
		elem := c.lru.PushFront(ent)
		c.entries[key] = elem
		c.usedBytes += estBytes
	}
	for (c.lru.Len() > ancientTxInfoCacheMaxBlocks || c.usedBytes > ancientTxInfoCacheMaxBytes) && c.lru.Len() > 1 {
		back := c.lru.Back()
		if back == nil {
			break
		}
		old := back.Value.(*ancientTxInfoCacheEntry)
		c.lru.Remove(back)
		delete(c.entries, old.key)
		c.usedBytes -= old.bytes
	}
}

func cloneTransactionInfos(in []*corepb.TransactionInfo) []*corepb.TransactionInfo {
	if in == nil {
		return nil
	}
	out := make([]*corepb.TransactionInfo, len(in))
	for i, info := range in {
		if info != nil {
			out[i] = proto.Clone(info).(*corepb.TransactionInfo)
		}
	}
	return out
}

func estimateTransactionInfosBytes(infos []*corepb.TransactionInfo) int {
	total := 64 + len(infos)*160
	for _, info := range infos {
		if info == nil {
			continue
		}
		total += len(info.Id) + len(info.ResMessage) + len(info.ContractAddress)
		for _, res := range info.ContractResult {
			total += len(res) + 24
		}
		for _, lg := range info.Log {
			if lg == nil {
				continue
			}
			total += 96 + len(lg.Address) + len(lg.Data) + len(lg.Topics)*48
		}
		total += len(info.InternalTransactions) * 192
	}
	return total
}
