package state

import (
	"bytes"
	"sync"

	"github.com/VictoriaMetrics/fastcache"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethdb"
)

type trieNodeCacheDB struct {
	ethdb.Database
	cache      *fastcache.Cache
	mu         sync.RWMutex
	generation uint64
}

// fastcache silently drops entries that don't fit in a 64 KiB chunk
// (including the key and the two uint16 lengths).
func cacheableTrieNode(value []byte) bool {
	return len(value) > 0 && len(value) < (64<<10)-common.HashLength-4
}

func (db *trieNodeCacheDB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	generation := db.generation
	if db.cache != nil && len(key) == common.HashLength {
		if value, ok := db.cache.HasGet(nil, key); ok {
			db.mu.RUnlock()
			return value, nil
		}
	}
	db.mu.RUnlock()
	value, err := db.Database.Get(key)
	if err != nil {
		return nil, err
	}
	if db.cache != nil && len(key) == common.HashLength && cacheableTrieNode(value) {
		// A read can span a commit. Never republish a pre-commit disk value.
		db.mu.RLock()
		if generation == db.generation {
			db.cache.Set(key, value)
		}
		db.mu.RUnlock()
	}
	return value, nil
}

func (db *trieNodeCacheDB) Has(key []byte) (bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.cache != nil && len(key) == common.HashLength && db.cache.Has(key) {
		return true, nil
	}
	return db.Database.Has(key)
}

func (db *trieNodeCacheDB) Put(key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.Database.Put(key, value); err != nil {
		return err
	}
	db.generation++
	if db.cache != nil && len(key) == common.HashLength {
		if cacheableTrieNode(value) {
			db.cache.Set(key, value)
		} else {
			db.cache.Del(key)
		}
	}
	return nil
}

func (db *trieNodeCacheDB) Delete(key []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.Database.Delete(key); err != nil {
		return err
	}
	db.generation++
	if db.cache != nil && len(key) == common.HashLength {
		db.cache.Del(key)
	}
	return nil
}

func (db *trieNodeCacheDB) DeleteRange(start, end []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.Database.DeleteRange(start, end); err != nil {
		return err
	}
	db.generation++
	if db.cache != nil {
		db.cache.Reset()
	}
	return nil
}

func (db *trieNodeCacheDB) NewBatch() ethdb.Batch {
	return &trieNodeCacheBatch{
		Batch: db.Database.NewBatch(),
		db:    db,
	}
}

func (db *trieNodeCacheDB) NewBatchWithSize(size int) ethdb.Batch {
	return &trieNodeCacheBatch{
		Batch: db.Database.NewBatchWithSize(size),
		db:    db,
	}
}

type trieNodeCacheBatch struct {
	ethdb.Batch
	db      *trieNodeCacheDB
	pending []trieNodeCacheOp
}

// A nil key clears the cache. A nil value evicts a single key.
type trieNodeCacheOp struct {
	key, value []byte
}

func (b *trieNodeCacheBatch) Put(key, value []byte) error {
	if err := b.Batch.Put(key, value); err != nil {
		return err
	}
	if b.db.cache != nil && len(key) == common.HashLength {
		op := trieNodeCacheOp{key: bytes.Clone(key)}
		if cacheableTrieNode(value) {
			op.value = bytes.Clone(value)
		}
		b.pending = append(b.pending, op)
	}
	return nil
}

func (b *trieNodeCacheBatch) Delete(key []byte) error {
	if err := b.Batch.Delete(key); err != nil {
		return err
	}
	if b.db.cache != nil && len(key) == common.HashLength {
		b.pending = append(b.pending, trieNodeCacheOp{key: bytes.Clone(key)})
	}
	return nil
}

func (b *trieNodeCacheBatch) DeleteRange(start, end []byte) error {
	if err := b.Batch.DeleteRange(start, end); err != nil {
		return err
	}
	if b.db.cache != nil {
		b.pending = append(b.pending, trieNodeCacheOp{})
	}
	return nil
}

func (b *trieNodeCacheBatch) Write() error {
	b.db.mu.Lock()
	defer b.db.mu.Unlock()
	if err := b.Batch.Write(); err != nil {
		return err
	}
	b.db.generation++
	for _, op := range b.pending {
		switch {
		case op.key == nil:
			b.db.cache.Reset()
		case op.value == nil:
			b.db.cache.Del(op.key)
		default:
			b.db.cache.Set(op.key, op.value)
		}
	}
	b.clearPending()
	return nil
}

func (b *trieNodeCacheBatch) clearPending() {
	clear(b.pending)
	b.pending = b.pending[:0]
}

func (b *trieNodeCacheBatch) Reset() {
	b.Batch.Reset()
	b.clearPending()
}
