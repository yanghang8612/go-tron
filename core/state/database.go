package state

import (
	"sync"
	"sync/atomic"

	"github.com/VictoriaMetrics/fastcache"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/trie"
	"github.com/ethereum/go-ethereum/triedb"
	"github.com/ethereum/go-ethereum/triedb/hashdb"
)

// DatabaseConfig tunes the in-process trie database wrapper.
type DatabaseConfig struct {
	// CleanTrieCacheSizeBytes enables the in-process trie-node cache for
	// java-tron accountStateRoot trie reads/writes. Internal full state no
	// longer uses a trie-backed root.
	CleanTrieCacheSizeBytes int
	// CodeCacheSizeBytes bounds the database-owned cache of successfully read,
	// content-addressed contract bytecode. Zero disables it.
	CodeCacheSizeBytes int
	// RecordStoragePreimages opts into persisting reverse mappings from physical
	// ContractStorage row keys (32B legacy and 48B Proposal 99/102 optimized)
	// back to original 32-byte TVM storage slots under the sp1- rawdb prefix.
	RecordStoragePreimages bool
	// StoragePreimageCacheSizeBytes bounds the fixed-size dedup cache when
	// RecordStoragePreimages is true. Zero uses DefaultStoragePreimageCacheSizeBytes;
	// negative values (DisableStoragePreimageCache) disable cross-block dedup
	// while keeping preimage recording enabled.
	StoragePreimageCacheSizeBytes int
}

// Database wraps state storage plus the independent java-tron accountStateRoot trie.
type Database struct {
	disk             ethdb.Database
	trieDisk         ethdb.Database
	trieDB           *triedb.Database
	trieNodeCache    *fastcache.Cache
	codeCache        *stateCodeCache
	storagePreimages *storagePreimageCache

	// stateObjectPool spans the short-lived StateDB instances created when a
	// sync drain ends at a temporary buffer gap. It is guarded because Database
	// is also shared by RPC/read-only StateDBs while canonical execution runs.
	stateObjectPoolMu sync.Mutex
	stateObjectPool   []*stateObject

	// optStorageState caches whether Proposal 99/102 48-byte OptimizedStorageRowKey
	// rows can exist in this database (0 = unknown, 1 = known-absent, 2 = active).
	optStorageState atomic.Uint32
}

const (
	optStorageStateUnknown uint32 = 0
	optStorageStateAbsent  uint32 = 1
	optStorageStateActive  uint32 = 2
)

func (db *Database) markOptimizedStorageActive() {
	if db != nil {
		db.optStorageState.Store(optStorageStateActive)
	}
}

// NewDatabase creates a state database.
func NewDatabase(diskdb ethdb.Database) *Database {
	return NewDatabaseWithConfig(diskdb, DatabaseConfig{
		CodeCacheSizeBytes: DefaultStateCodeCacheSizeBytes,
	})
}

// NewDatabaseWithConfig creates a state database with explicit trie cache
// settings for the independent java-tron accountStateRoot trie.
func NewDatabaseWithConfig(diskdb ethdb.Database, cfg DatabaseConfig) *Database {
	if cfg.CleanTrieCacheSizeBytes < 0 {
		cfg.CleanTrieCacheSizeBytes = 0
	}
	if cfg.CodeCacheSizeBytes < 0 {
		cfg.CodeCacheSizeBytes = 0
	}
	trieDisk := diskdb
	var trieNodeCache *fastcache.Cache
	if cfg.CleanTrieCacheSizeBytes > 0 {
		trieNodeCache = fastcache.New(cfg.CleanTrieCacheSizeBytes)
		trieDisk = &trieNodeCacheDB{
			Database: diskdb,
			cache:    trieNodeCache,
		}
	}
	trieDBCfg := &triedb.Config{
		// The wrapper above provides the cache; leaving hashdb's separate clean
		// cache disabled avoids holding the same blobs twice.
		HashDB: &hashdb.Config{CleanCacheSize: 0},
	}
	trieDB := triedb.NewDatabase(trieDisk, trieDBCfg)
	var storagePreimages *storagePreimageCache
	if cfg.RecordStoragePreimages {
		cacheBytes := cfg.StoragePreimageCacheSizeBytes
		if cacheBytes == 0 {
			cacheBytes = DefaultStoragePreimageCacheSizeBytes
		} else if cacheBytes < 0 {
			cacheBytes = 0
		}
		storagePreimages = newStoragePreimageCacheForDisk(diskdb, cacheBytes)
	}
	db := &Database{
		disk:             diskdb,
		trieDisk:         trieDisk,
		trieDB:           trieDB,
		trieNodeCache:    trieNodeCache,
		codeCache:        newStateCodeCache(cfg.CodeCacheSizeBytes),
		storagePreimages: storagePreimages,
	}
	return db
}

// OpenTrie opens the independent java-tron accountStateRoot trie at root.
func (db *Database) OpenTrie(root ethcommon.Hash) (*trie.Trie, error) {
	return trie.New(trie.TrieID(root), db.trieDB)
}

// TrieDB returns the underlying java-tron accountStateRoot trie database.
func (db *Database) TrieDB() *triedb.Database {
	return db.trieDB
}

// DiskDB returns the underlying disk database.
func (db *Database) DiskDB() ethdb.Database {
	return db.disk
}

// ResetStoragePreimageCache invalidates preimage deduplication after a rewind
// or reset wipes the physical preimage rows, including peer Database caches.
func (db *Database) ResetStoragePreimageCache() {
	if db != nil {
		db.storagePreimages.reset()
	}
}

// Close releases database-owned in-process caches. The underlying disk
// database remains owned by the caller.
func (db *Database) Close() error {
	if db == nil {
		return nil
	}
	db.stateObjectPoolMu.Lock()
	clear(db.stateObjectPool)
	db.stateObjectPool = nil
	db.stateObjectPoolMu.Unlock()
	if db.codeCache != nil {
		db.codeCache.close()
	}
	if db.storagePreimages != nil {
		db.storagePreimages.close()
	}
	if db.trieDB == nil {
		return nil
	}
	err := db.trieDB.Close()
	if db.trieNodeCache != nil {
		db.trieNodeCache.Reset()
	}
	return err
}
