package snapshots

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/metrics"
)

const (
	// DefaultImmutableMetadataRoutingCacheBytes holds ~33k+ mainnet 1.5 KiB
	// metadata-history-routing pages in RAM so deep-cold contract lookups avoid
	// repeated openat/read/sha256 across thousands of tiny immutable files.
	DefaultImmutableMetadataRoutingCacheBytes = 128 << 20

	// DefaultImmutableSystemRoutingCacheBytes bounds decoded small-system routing
	// and authenticated broad system-history-routing objects in RAM.
	DefaultImmutableSystemRoutingCacheBytes = 96 << 20

	// DefaultImmutableAccountRoutingPageBytes bounds verified 4 KiB leaf pages
	// cached per open account-history-routing reader (directory pages get an
	// additional small fixed cap).
	DefaultImmutableAccountRoutingPageBytes = 16 << 20

	// DefaultImmutableStorageRoutingPageBytes bounds verified 4 KiB leaf pages
	// shared across open storage-history-routing shard readers.
	DefaultImmutableStorageRoutingPageBytes = 32 << 20

	// DefaultImmutableAuxKVRoutingPageBytes bounds verified 4 KiB leaf pages
	// shared across open auxiliary-kv-history-routing shard readers.
	DefaultImmutableAuxKVRoutingPageBytes = 16 << 20

	// DefaultImmutableAccessorCacheReaders bounds simultaneously open read-only
	// .kv accessor descriptors retained across cold-history queries.
	DefaultImmutableAccessorCacheReaders = 2048

	// DefaultImmutableAccessorCacheBytes bounds estimated RAM retained across
	// cached uncompressed and compressed .kv accessor readers.
	DefaultImmutableAccessorCacheBytes = 256 << 20

	// DefaultImmutableSegmentCacheReaders bounds simultaneously open read-only
	// .seg history segment descriptors retained across cold-history queries.
	DefaultImmutableSegmentCacheReaders = 256

	// DefaultImmutableSegmentCacheBytes bounds estimated RAM retained across
	// cached .seg history segment readers and their bounded decompressed-block
	// caches.
	DefaultImmutableSegmentCacheBytes = 64 << 20

	// DefaultImmutableEventLogCacheReaders bounds simultaneously open read-only
	// EventLog segment descriptors retained across cold eth_getLogs queries.
	DefaultImmutableEventLogCacheReaders = 32

	// DefaultImmutableEventLogCacheBytes bounds estimated Go heap retained
	// across cached EventLog segment readers and their decoded topic/payload/row
	// caches inside the coordinated snapshot heap cache budget.
	DefaultImmutableEventLogCacheBytes = 64 << 20

	immutableAccountRoutingMaxOpenFiles      = 64
	immutableStorageRoutingMaxOpenFiles      = 512
	immutableAuxKVRoutingMaxOpenFiles        = 256
	immutableAccountRoutingDirPageMin        = 64
	immutableAccountRoutingDirPageMax        = 512
	immutableStorageRoutingDirPageMax        = 4096
	immutableAuxKVRoutingDirPageMax          = 2048
	immutableAccountRoutingLeafPageMin       = 64
	immutableSystemRoutingFullDecodeMaxBytes = 4 << 20
	immutableAccessorCacheBlocks             = 4
	immutableAccessorUncompressedChargeBytes = 64 << 10
	immutableAccessorCompressedChargeBytes   = 256 << 10
	immutableSegmentCacheBlocks              = 4
	immutableSegmentUncompressedChargeBytes  = 64 << 10
	immutableSegmentCompressedChargeBytes    = 1 << 20
	immutableEventLogMaxOpenFDs              = DefaultImmutableEventLogCacheReaders
	immutableEventLogBaseChargeBytes         = 32 << 10
)

var (
	immutableCacheMetaHits             = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/metadata_routing/hits", nil)
	immutableCacheMetaMisses           = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/metadata_routing/misses", nil)
	immutableCacheMetaBytes            = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/metadata_routing/bytes", nil)
	immutableCacheSystemHits           = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/system_routing/hits", nil)
	immutableCacheSystemMisses         = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/system_routing/misses", nil)
	immutableCacheSystemBytes          = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/system_routing/bytes", nil)
	immutableCacheAccountHits          = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/account_routing/hits", nil)
	immutableCacheAccountMisses        = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/account_routing/misses", nil)
	immutableCacheAccountOpenFDs       = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/account_routing/open_fds", nil)
	immutableCacheStorageHits          = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/storage_routing/hits", nil)
	immutableCacheStorageMisses        = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/storage_routing/misses", nil)
	immutableCacheStorageOpenFDs       = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/storage_routing/open_fds", nil)
	immutableCacheAuxKVHits            = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/aux_kv_routing/hits", nil)
	immutableCacheAuxKVMisses          = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/aux_kv_routing/misses", nil)
	immutableCacheAuxKVOpenFDs         = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/aux_kv_routing/open_fds", nil)
	immutableCacheAccessorHits         = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/accessor/hits", nil)
	immutableCacheAccessorMisses       = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/accessor/misses", nil)
	immutableCacheAccessorOpenFDs      = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/accessor/open_fds", nil)
	immutableCacheAccessorBytes        = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/accessor/bytes", nil)
	immutableCacheSegmentHits          = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/segment/hits", nil)
	immutableCacheSegmentMisses        = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/segment/misses", nil)
	immutableCacheSegmentOpenFDs       = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/segment/open_fds", nil)
	immutableCacheSegmentBytes         = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/segment/bytes", nil)
	immutableCacheEventLogHits         = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/event_log/hits", nil)
	immutableCacheEventLogMisses       = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/event_log/misses", nil)
	immutableCacheEventLogOpenFDs      = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/event_log/open_fds", nil)
	immutableCacheEventLogBytes        = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/event_log/bytes", nil)
	immutableCacheEventLogRetiredBytes = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/event_log/retired_bytes", nil)
	immutableCacheBudgetBytes          = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"immutable_read_cache/budget_bytes", nil)
	immutableCacheEvictions            = metrics.GetOrRegisterCounter(defaultColdSnapshotMetrics+"immutable_read_cache/evictions", nil)
)

// ImmutableReadCacheConfig configures bounded in-process caching of
// content-addressed immutable cold-history routing and .kv accessor artifacts.
// Zero fields use production defaults; negative fields disable that sub-cache.
type ImmutableReadCacheConfig struct {
	MetadataRoutingMaxBytes int
	SystemRoutingMaxBytes   int
	AccountRoutingPageBytes int
	StorageRoutingPageBytes int
	AuxKVRoutingPageBytes   int
	AccessorMaxReaders      int
	AccessorMaxBytes        int
	SegmentMaxReaders       int
	SegmentMaxBytes         int
	EventLogMaxReaders      int
	EventLogMaxBytes        int
	DecodedBlockCacheBytes  int
}

// DefaultImmutableReadCacheConfig returns bounded production defaults suitable
// for archive RPC serving with zero disk overhead.
func DefaultImmutableReadCacheConfig() ImmutableReadCacheConfig {
	return ImmutableReadCacheConfig{
		MetadataRoutingMaxBytes: DefaultImmutableMetadataRoutingCacheBytes,
		SystemRoutingMaxBytes:   DefaultImmutableSystemRoutingCacheBytes,
		AccountRoutingPageBytes: DefaultImmutableAccountRoutingPageBytes,
		StorageRoutingPageBytes: DefaultImmutableStorageRoutingPageBytes,
		AuxKVRoutingPageBytes:   DefaultImmutableAuxKVRoutingPageBytes,
		AccessorMaxReaders:      DefaultImmutableAccessorCacheReaders,
		AccessorMaxBytes:        DefaultImmutableAccessorCacheBytes,
		SegmentMaxReaders:       DefaultImmutableSegmentCacheReaders,
		SegmentMaxBytes:         DefaultImmutableSegmentCacheBytes,
		EventLogMaxReaders:      DefaultImmutableEventLogCacheReaders,
		EventLogMaxBytes:        DefaultImmutableEventLogCacheBytes,
		DecodedBlockCacheBytes:  DefaultImmutableDecodedBlockCacheBytes,
	}
}

// TotalBudgetBytes returns the sum of positive byte budgets configured across
// all sub-caches.
func (cfg ImmutableReadCacheConfig) TotalBudgetBytes() int {
	norm := normalizeImmutableReadCacheConfig(cfg)
	total := 0
	for _, b := range []int{
		norm.MetadataRoutingMaxBytes,
		norm.SystemRoutingMaxBytes,
		norm.AccountRoutingPageBytes,
		norm.StorageRoutingPageBytes,
		norm.AuxKVRoutingPageBytes,
		norm.AccessorMaxBytes,
		norm.SegmentMaxBytes,
		norm.EventLogMaxBytes,
		norm.DecodedBlockCacheBytes,
	} {
		if b > 0 {
			total += b
		}
	}
	return total
}

// ImmutableReadCacheConfigForHeapLimit coordinates the immutable cold-history
// read cache budget with the process Go heap limit (GOMEMLIMIT). Unconstrained
// hosts and hosts with GOMEMLIMIT >= 8 GiB keep full production defaults
// unchanged; smaller heaps scale sub-caches proportionally down to operational
// floors so memory-constrained nodes stay comfortably inside GOMEMLIMIT.
func ImmutableReadCacheConfigForHeapLimit(heapLimitBytes int64) ImmutableReadCacheConfig {
	def := DefaultImmutableReadCacheConfig()
	if heapLimitBytes <= 0 || heapLimitBytes == math.MaxInt64 || heapLimitBytes >= snapshotHeapCacheFullBudgetThreshold {
		return def
	}
	defTotal := int64(def.TotalBudgetBytes())
	target := heapLimitBytes / 10
	if target >= defTotal {
		return def
	}
	const minBudget = int64(64 << 20)
	if target < minBudget {
		target = minBudget
	}
	scale := func(v, floor int) int {
		scaled := int(int64(v) * target / defTotal)
		if scaled < floor {
			return floor
		}
		return scaled
	}
	return ImmutableReadCacheConfig{
		MetadataRoutingMaxBytes: scale(def.MetadataRoutingMaxBytes, 12<<20),
		SystemRoutingMaxBytes:   scale(def.SystemRoutingMaxBytes, 10<<20),
		AccountRoutingPageBytes: scale(def.AccountRoutingPageBytes, 4<<20),
		StorageRoutingPageBytes: scale(def.StorageRoutingPageBytes, 6<<20),
		AuxKVRoutingPageBytes:   scale(def.AuxKVRoutingPageBytes, 4<<20),
		AccessorMaxReaders:      scale(def.AccessorMaxReaders, 256),
		AccessorMaxBytes:        scale(def.AccessorMaxBytes, 20<<20),
		SegmentMaxReaders:       scale(def.SegmentMaxReaders, 32),
		SegmentMaxBytes:         scale(def.SegmentMaxBytes, 12<<20),
		EventLogMaxReaders:      scale(def.EventLogMaxReaders, 8),
		EventLogMaxBytes:        scale(def.EventLogMaxBytes, 8<<20),
		DecodedBlockCacheBytes:  scale(def.DecodedBlockCacheBytes, 8<<20),
	}
}

// DefaultImmutableReadCacheConfigForRuntime derives the cache budget from the
// active runtime GOMEMLIMIT (debug.SetMemoryLimit(-1)).
func DefaultImmutableReadCacheConfigForRuntime() ImmutableReadCacheConfig {
	return ImmutableReadCacheConfigForHeapLimit(debug.SetMemoryLimit(-1))
}

func normalizeImmutableReadCacheConfig(cfg ImmutableReadCacheConfig) ImmutableReadCacheConfig {
	if cfg.MetadataRoutingMaxBytes == 0 {
		cfg.MetadataRoutingMaxBytes = DefaultImmutableMetadataRoutingCacheBytes
	}
	if cfg.SystemRoutingMaxBytes == 0 {
		cfg.SystemRoutingMaxBytes = DefaultImmutableSystemRoutingCacheBytes
	}
	if cfg.AccountRoutingPageBytes == 0 {
		cfg.AccountRoutingPageBytes = DefaultImmutableAccountRoutingPageBytes
	}
	if cfg.StorageRoutingPageBytes == 0 {
		cfg.StorageRoutingPageBytes = DefaultImmutableStorageRoutingPageBytes
	}
	if cfg.AuxKVRoutingPageBytes == 0 {
		cfg.AuxKVRoutingPageBytes = DefaultImmutableAuxKVRoutingPageBytes
	}
	if cfg.AccessorMaxReaders == 0 {
		cfg.AccessorMaxReaders = DefaultImmutableAccessorCacheReaders
	}
	if cfg.AccessorMaxBytes == 0 {
		cfg.AccessorMaxBytes = DefaultImmutableAccessorCacheBytes
	}
	if cfg.SegmentMaxReaders == 0 {
		cfg.SegmentMaxReaders = DefaultImmutableSegmentCacheReaders
	}
	if cfg.SegmentMaxBytes == 0 {
		cfg.SegmentMaxBytes = DefaultImmutableSegmentCacheBytes
	}
	if cfg.EventLogMaxReaders == 0 {
		cfg.EventLogMaxReaders = DefaultImmutableEventLogCacheReaders
	}
	if cfg.EventLogMaxBytes == 0 {
		cfg.EventLogMaxBytes = DefaultImmutableEventLogCacheBytes
	}
	if cfg.DecodedBlockCacheBytes == 0 {
		cfg.DecodedBlockCacheBytes = DefaultImmutableDecodedBlockCacheBytes
	}
	return cfg
}

// ImmutableReadCacheStats summarizes current occupancy and lifetime hit/miss
// counters for one ImmutableReadCache instance.
type ImmutableReadCacheStats struct {
	MetadataHits         uint64
	MetadataMisses       uint64
	MetadataEntries      int
	MetadataBytes        int
	SystemHits           uint64
	SystemMisses         uint64
	SystemEntries        int
	SystemBytes          int
	AccountHits          uint64
	AccountMisses        uint64
	AccountOpenFDs       int
	AccountPageHits      uint64
	AccountPageMisses    uint64
	StorageHits          uint64
	StorageMisses        uint64
	StorageOpenFDs       int
	StoragePageHits      uint64
	StoragePageMisses    uint64
	AuxKVHits            uint64
	AuxKVMisses          uint64
	AuxKVOpenFDs         int
	AuxKVPageHits        uint64
	AuxKVPageMisses      uint64
	AccessorHits         uint64
	AccessorMisses       uint64
	AccessorOpenFDs      int
	AccessorBytes        int
	SegmentHits          uint64
	SegmentMisses        uint64
	SegmentOpenFDs       int
	SegmentBytes         int
	EventLogHits         uint64
	EventLogMisses       uint64
	EventLogOpenFDs      int
	EventLogBytes        int
	EventLogRetiredFDs   int
	EventLogRetiredBytes int
	DecodedBlockHits     uint64
	DecodedBlockMisses   uint64
	DecodedBlockBytes    int
	Evictions            uint64
}

type immutableMetadataRoutingKey struct {
	path      string
	size      uint64
	checksum  string
	rows      uint64
	fromTxNum uint64
	toTxNum   uint64
}

type immutableMetadataRoutingEntry struct {
	key    immutableMetadataRoutingKey
	rows   map[[32]byte]metadataSourceFilter
	charge int
}

type immutableSystemRoutingKey struct {
	kind      SegmentKind
	path      string
	size      uint64
	checksum  string
	rows      uint64
	fromTxNum uint64
	toTxNum   uint64
}

type immutableSystemRoutingEntry struct {
	key     immutableSystemRoutingKey
	decoded *systemHistoryRouting
	indexed *systemHistoryRoutingIndex
	raw     []byte
	charge  int
}

type immutableAccountRoutingKey struct {
	path       string
	size       uint64
	lookupRoot string
	rows       uint64
	fromTxNum  uint64
	toTxNum    uint64
}

type immutableAccessorKey struct {
	path      string
	size      uint64
	checksum  string
	rows      uint64
	fromTxNum uint64
	toTxNum   uint64
}

// ImmutableReadCache caches authenticated, immutable cold-history routing
// objects and open read-only file descriptors bound to exact manifest
// identities. Every entry is invalidated on manifest advancement or retired
// file removal, and FD-backed entries are ref-counted so concurrent requests
// never race with eviction or Close.
type ImmutableReadCache struct {
	dir string
	cfg ImmutableReadCacheConfig

	mu            sync.Mutex
	closed        bool
	evictEpoch    uint64
	retiringPaths map[string]int

	metaEntries map[immutableMetadataRoutingKey]*list.Element
	metaLRU     *list.List
	metaBytes   int
	metaByPath  map[string]map[immutableMetadataRoutingKey]struct{}

	sysEntries map[immutableSystemRoutingKey]*list.Element
	sysLRU     *list.List
	sysBytes   int
	sysByPath  map[string]map[immutableSystemRoutingKey]struct{}

	accEntries   map[immutableAccountRoutingKey]*list.Element
	accLRU       *list.List
	accByPath    map[string]map[immutableAccountRoutingKey]struct{}
	accPageMu    sync.Mutex
	accDirPages  *accountRoutingPageLRU
	accLeafPages *accountRoutingPageLRU

	storEntries   map[immutableAccountRoutingKey]*list.Element
	storLRU       *list.List
	storByPath    map[string]map[immutableAccountRoutingKey]struct{}
	storPageMu    sync.Mutex
	storDirPages  *accountRoutingPageLRU
	storLeafPages *accountRoutingPageLRU

	auxEntries   map[immutableAccountRoutingKey]*list.Element
	auxLRU       *list.List
	auxByPath    map[string]map[immutableAccountRoutingKey]struct{}
	auxPageMu    sync.Mutex
	auxDirPages  *accountRoutingPageLRU
	auxLeafPages *accountRoutingPageLRU

	kvEntries map[immutableAccessorKey]*list.Element
	kvLRU     *list.List
	kvBytes   int
	kvByPath  map[string]map[immutableAccessorKey]struct{}

	segEntries map[immutableAccessorKey]*list.Element
	segLRU     *list.List
	segBytes   int
	segByPath  map[string]map[immutableAccessorKey]struct{}

	evLogEntries      map[immutableAccessorKey]*list.Element
	evLogLRU          *list.List
	evLogBytes        int
	evLogByPath       map[string]map[immutableAccessorKey]struct{}
	evLogRetired      map[*cachedEventLogSegment]struct{}
	evLogRetiredBytes int
	openEventLogFn    func(dir string, ref SegmentRef) (*EventLogSegment, error)

	decodedBlocks *compressedBlockSharedCache

	statsMetaHits       atomic.Uint64
	statsMetaMisses     atomic.Uint64
	statsSysHits        atomic.Uint64
	statsSysMisses      atomic.Uint64
	statsAccHits        atomic.Uint64
	statsAccMisses      atomic.Uint64
	statsAccPageHits    atomic.Uint64
	statsAccPageMisses  atomic.Uint64
	statsStorHits       atomic.Uint64
	statsStorMisses     atomic.Uint64
	statsStorPageHits   atomic.Uint64
	statsStorPageMisses atomic.Uint64
	statsAuxHits        atomic.Uint64
	statsAuxMisses      atomic.Uint64
	statsAuxPageHits    atomic.Uint64
	statsAuxPageMisses  atomic.Uint64
	statsKVHits         atomic.Uint64
	statsKVMisses       atomic.Uint64
	statsSegHits        atomic.Uint64
	statsSegMisses      atomic.Uint64
	statsEvLogHits      atomic.Uint64
	statsEvLogMisses    atomic.Uint64
	statsEvictions      atomic.Uint64
}

var immutableReadCacheRegistry struct {
	mu       sync.Mutex
	byDir    map[string]map[*ImmutableReadCache]struct{}
	retiring map[string]map[string]int
}

func normalizeImmutableReadCacheDir(dir string) string {
	return canonicalSnapshotPath(dir)
}

func registerImmutableReadCache(dir string, c *ImmutableReadCache) {
	if dir == "" || c == nil {
		return
	}
	clean := normalizeImmutableReadCacheDir(dir)
	immutableReadCacheRegistry.mu.Lock()
	defer immutableReadCacheRegistry.mu.Unlock()
	if active := immutableReadCacheRegistry.retiring[clean]; len(active) > 0 {
		for relPath, count := range active {
			c.retiringPaths[relPath] += count
		}
	}
	if immutableReadCacheRegistry.byDir == nil {
		immutableReadCacheRegistry.byDir = make(map[string]map[*ImmutableReadCache]struct{})
	}
	set := immutableReadCacheRegistry.byDir[clean]
	if set == nil {
		set = make(map[*ImmutableReadCache]struct{})
		immutableReadCacheRegistry.byDir[clean] = set
	}
	set[c] = struct{}{}
}

func unregisterImmutableReadCache(dir string, c *ImmutableReadCache) {
	if dir == "" || c == nil {
		return
	}
	clean := normalizeImmutableReadCacheDir(dir)
	immutableReadCacheRegistry.mu.Lock()
	defer immutableReadCacheRegistry.mu.Unlock()
	set := immutableReadCacheRegistry.byDir[clean]
	if set == nil {
		return
	}
	delete(set, c)
	if len(set) == 0 {
		delete(immutableReadCacheRegistry.byDir, clean)
	}
}

func evictImmutableReadCachesForPath(dir, relPath string) {
	if dir == "" || relPath == "" {
		return
	}
	clean := normalizeImmutableReadCacheDir(dir)
	immutableReadCacheRegistry.mu.Lock()
	set := immutableReadCacheRegistry.byDir[clean]
	if len(set) == 0 {
		immutableReadCacheRegistry.mu.Unlock()
		return
	}
	caches := make([]*ImmutableReadCache, 0, len(set))
	for c := range set {
		caches = append(caches, c)
	}
	immutableReadCacheRegistry.mu.Unlock()
	for _, c := range caches {
		c.EvictPath(relPath)
	}
}

// beginEvictImmutableReadCachesForPath coordinates cache eviction with physical
// os.Remove across every ImmutableReadCache registered for dir (including any
// cache instantiated mid-unlink). Callers MUST invoke the returned finish func
// after physical removal completes or fails.
func beginEvictImmutableReadCachesForPath(dir, relPath string) func() {
	if dir == "" || relPath == "" {
		return func() {}
	}
	clean := normalizeImmutableReadCacheDir(dir)
	immutableReadCacheRegistry.mu.Lock()
	if immutableReadCacheRegistry.retiring == nil {
		immutableReadCacheRegistry.retiring = make(map[string]map[string]int)
	}
	dirRetiring := immutableReadCacheRegistry.retiring[clean]
	if dirRetiring == nil {
		dirRetiring = make(map[string]int)
		immutableReadCacheRegistry.retiring[clean] = dirRetiring
	}
	dirRetiring[relPath]++
	set := immutableReadCacheRegistry.byDir[clean]
	caches := make([]*ImmutableReadCache, 0, len(set))
	initialSet := make(map[*ImmutableReadCache]struct{}, len(set))
	for c := range set {
		caches = append(caches, c)
		initialSet[c] = struct{}{}
	}
	immutableReadCacheRegistry.mu.Unlock()

	entered := make(map[*ImmutableReadCache]bool, len(caches))
	var once sync.Once
	finish := func() {
		once.Do(func() {
			immutableReadCacheRegistry.mu.Lock()
			if dirRetiring := immutableReadCacheRegistry.retiring[clean]; dirRetiring != nil {
				if n := dirRetiring[relPath]; n <= 1 {
					delete(dirRetiring, relPath)
				} else {
					dirRetiring[relPath] = n - 1
				}
				if len(dirRetiring) == 0 {
					delete(immutableReadCacheRegistry.retiring, clean)
				}
			}
			currentSet := immutableReadCacheRegistry.byDir[clean]
			toEnd := make([]*ImmutableReadCache, 0, len(currentSet))
			for c := range currentSet {
				// End eviction on caches from the initial snapshot only if
				// they actually entered beginEvictPath, plus any cache newly
				// registered after dirRetiring[relPath]++ (which inherited it).
				if _, wasInitial := initialSet[c]; !wasInitial || entered[c] {
					toEnd = append(toEnd, c)
				}
			}
			immutableReadCacheRegistry.mu.Unlock()
			for _, c := range toEnd {
				c.endEvictPath(relPath)
			}
		})
	}
	completed := false
	defer func() {
		if !completed {
			finish()
		}
	}()

	for _, c := range caches {
		if c.beginEvictPath(relPath) {
			entered[c] = true
		}
	}
	completed = true
	return finish
}

func newImmutableReadCache(dir string, cfg ImmutableReadCacheConfig) *ImmutableReadCache {
	norm := normalizeImmutableReadCacheConfig(cfg)
	leafCap := 1
	dirCap := 1
	if norm.AccountRoutingPageBytes > 0 {
		leafCap = max(immutableAccountRoutingLeafPageMin, norm.AccountRoutingPageBytes/accountRoutingPageBytes)
		dirCap = min(immutableAccountRoutingDirPageMax, max(immutableAccountRoutingDirPageMin, leafCap/8))
	}
	storLeafCap := 1
	storDirCap := 1
	if norm.StorageRoutingPageBytes > 0 {
		storLeafCap = max(immutableAccountRoutingLeafPageMin, norm.StorageRoutingPageBytes/storageRoutingPageBytes)
		storDirCap = min(immutableStorageRoutingDirPageMax, max(immutableAccountRoutingDirPageMin, storLeafCap/2))
	}
	auxLeafCap := 1
	auxDirCap := 1
	if norm.AuxKVRoutingPageBytes > 0 {
		auxLeafCap = max(immutableAccountRoutingLeafPageMin, norm.AuxKVRoutingPageBytes/hashedRoutingPageBytes)
		auxDirCap = min(immutableAuxKVRoutingDirPageMax, max(immutableAccountRoutingDirPageMin, auxLeafCap/2))
	}
	c := &ImmutableReadCache{
		dir:           normalizeImmutableReadCacheDir(dir),
		cfg:           norm,
		retiringPaths: make(map[string]int),
		metaEntries:   make(map[immutableMetadataRoutingKey]*list.Element),
		metaLRU:       list.New(),
		metaByPath:    make(map[string]map[immutableMetadataRoutingKey]struct{}),
		sysEntries:    make(map[immutableSystemRoutingKey]*list.Element),
		sysLRU:        list.New(),
		sysByPath:     make(map[string]map[immutableSystemRoutingKey]struct{}),
		accEntries:    make(map[immutableAccountRoutingKey]*list.Element),
		accLRU:        list.New(),
		accByPath:     make(map[string]map[immutableAccountRoutingKey]struct{}),
		accDirPages:   newAccountRoutingPageLRU(dirCap),
		accLeafPages:  newAccountRoutingPageLRU(leafCap),
		storEntries:   make(map[immutableAccountRoutingKey]*list.Element),
		storLRU:       list.New(),
		storByPath:    make(map[string]map[immutableAccountRoutingKey]struct{}),
		storDirPages:  newAccountRoutingPageLRU(storDirCap),
		storLeafPages: newAccountRoutingPageLRU(storLeafCap),
		auxEntries:    make(map[immutableAccountRoutingKey]*list.Element),
		auxLRU:        list.New(),
		auxByPath:     make(map[string]map[immutableAccountRoutingKey]struct{}),
		auxDirPages:   newAccountRoutingPageLRU(auxDirCap),
		auxLeafPages:  newAccountRoutingPageLRU(auxLeafCap),
		kvEntries:     make(map[immutableAccessorKey]*list.Element),
		kvLRU:         list.New(),
		kvByPath:      make(map[string]map[immutableAccessorKey]struct{}),
		segEntries:    make(map[immutableAccessorKey]*list.Element),
		segLRU:        list.New(),
		segByPath:     make(map[string]map[immutableAccessorKey]struct{}),
		evLogEntries:  make(map[immutableAccessorKey]*list.Element),
		evLogLRU:      list.New(),
		evLogByPath:   make(map[string]map[immutableAccessorKey]struct{}),
		evLogRetired:  make(map[*cachedEventLogSegment]struct{}),
		decodedBlocks: newCompressedBlockSharedCache(norm.DecodedBlockCacheBytes),
	}
	registerImmutableReadCache(dir, c)
	immutableCacheBudgetBytes.Update(int64(norm.TotalBudgetBytes()))
	return c
}

// Stats returns a point-in-time snapshot of cache occupancy and counters.
func (c *ImmutableReadCache) Stats() ImmutableReadCacheStats {
	if c == nil {
		return ImmutableReadCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshEvLogChargesLocked()
	decHits, decMisses, decBytes := c.decodedBlocks.stats()
	return ImmutableReadCacheStats{
		MetadataHits:         c.statsMetaHits.Load(),
		MetadataMisses:       c.statsMetaMisses.Load(),
		MetadataEntries:      len(c.metaEntries),
		MetadataBytes:        c.metaBytes,
		SystemHits:           c.statsSysHits.Load(),
		SystemMisses:         c.statsSysMisses.Load(),
		SystemEntries:        len(c.sysEntries),
		SystemBytes:          c.sysBytes,
		AccountHits:          c.statsAccHits.Load(),
		AccountMisses:        c.statsAccMisses.Load(),
		AccountOpenFDs:       len(c.accEntries),
		AccountPageHits:      c.statsAccPageHits.Load(),
		AccountPageMisses:    c.statsAccPageMisses.Load(),
		StorageHits:          c.statsStorHits.Load(),
		StorageMisses:        c.statsStorMisses.Load(),
		StorageOpenFDs:       len(c.storEntries),
		StoragePageHits:      c.statsStorPageHits.Load(),
		StoragePageMisses:    c.statsStorPageMisses.Load(),
		AuxKVHits:            c.statsAuxHits.Load(),
		AuxKVMisses:          c.statsAuxMisses.Load(),
		AuxKVOpenFDs:         len(c.auxEntries),
		AuxKVPageHits:        c.statsAuxPageHits.Load(),
		AuxKVPageMisses:      c.statsAuxPageMisses.Load(),
		AccessorHits:         c.statsKVHits.Load(),
		AccessorMisses:       c.statsKVMisses.Load(),
		AccessorOpenFDs:      len(c.kvEntries),
		AccessorBytes:        c.kvBytes,
		SegmentHits:          c.statsSegHits.Load(),
		SegmentMisses:        c.statsSegMisses.Load(),
		SegmentOpenFDs:       len(c.segEntries),
		SegmentBytes:         c.segBytes,
		EventLogHits:         c.statsEvLogHits.Load(),
		EventLogMisses:       c.statsEvLogMisses.Load(),
		EventLogOpenFDs:      len(c.evLogEntries),
		EventLogBytes:        c.evLogBytes,
		EventLogRetiredFDs:   len(c.evLogRetired),
		EventLogRetiredBytes: c.evLogRetiredBytes,
		DecodedBlockHits:     decHits,
		DecodedBlockMisses:   decMisses,
		DecodedBlockBytes:    decBytes,
		Evictions:            c.statsEvictions.Load(),
	}
}

// Close clears all cached entries and closes every unreferenced open file
// descriptor. Any FD currently borrowed by an in-flight request is closed when
// that request releases its borrow.
func (c *ImmutableReadCache) Close() (firstErr error) {
	if c == nil {
		return nil
	}
	unregisterImmutableReadCache(c.dir, c)
	var closers []func() error
	defer func() {
		for _, fn := range closers {
			if err := fn(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}()

	alreadyClosed := false
	func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed {
			alreadyClosed = true
			return
		}
		c.closed = true
		c.evictEpoch++
		clear(c.retiringPaths)
		clear(c.metaEntries)
		c.metaLRU.Init()
		c.metaBytes = 0
		clear(c.metaByPath)

		clear(c.sysEntries)
		c.sysLRU.Init()
		c.sysBytes = 0
		clear(c.sysByPath)

		for k, elem := range c.accEntries {
			entry := elem.Value.(*cachedAccountRouting)
			delete(c.accEntries, k)
			if fn := c.retireAccountLocked(entry); fn != nil {
				closers = append(closers, fn)
			}
		}
		c.accLRU.Init()
		clear(c.accByPath)
		func() {
			c.accPageMu.Lock()
			defer c.accPageMu.Unlock()
			c.accDirPages.reset()
			c.accLeafPages.reset()
		}()

		for k, elem := range c.storEntries {
			entry := elem.Value.(*cachedHashedRouting)
			delete(c.storEntries, k)
			if fn := c.retireHashedLocked(entry); fn != nil {
				closers = append(closers, fn)
			}
		}
		c.storLRU.Init()
		clear(c.storByPath)
		func() {
			c.storPageMu.Lock()
			defer c.storPageMu.Unlock()
			c.storDirPages.reset()
			c.storLeafPages.reset()
		}()

		for k, elem := range c.auxEntries {
			entry := elem.Value.(*cachedHashedRouting)
			delete(c.auxEntries, k)
			if fn := c.retireHashedLocked(entry); fn != nil {
				closers = append(closers, fn)
			}
		}
		c.auxLRU.Init()
		clear(c.auxByPath)
		func() {
			c.auxPageMu.Lock()
			defer c.auxPageMu.Unlock()
			c.auxDirPages.reset()
			c.auxLeafPages.reset()
		}()

		for k, elem := range c.kvEntries {
			entry := elem.Value.(*cachedAccessorReader)
			delete(c.kvEntries, k)
			if fn := c.retireAccessorLocked(entry); fn != nil {
				closers = append(closers, fn)
			}
		}
		c.kvLRU.Init()
		c.kvBytes = 0
		clear(c.kvByPath)

		for k, elem := range c.segEntries {
			entry := elem.Value.(*cachedAccessorReader)
			delete(c.segEntries, k)
			if fn := c.retireAccessorLocked(entry); fn != nil {
				closers = append(closers, fn)
			}
		}
		c.segLRU.Init()
		c.segBytes = 0
		clear(c.segByPath)

		for k, elem := range c.evLogEntries {
			entry := elem.Value.(*cachedEventLogSegment)
			c.syncEvLogEntryChargeLocked(entry)
			delete(c.evLogEntries, k)
			if fn := c.retireEventLogLocked(entry); fn != nil {
				closers = append(closers, fn)
			}
		}
		c.evLogLRU.Init()
		c.evLogBytes = 0
		clear(c.evLogByPath)

		c.updateGaugesLocked()
	}()
	if alreadyClosed {
		return nil
	}

	c.decodedBlocks.close()
	return nil
}

// EvictPath removes every cached object or open reader referencing relPath and
// closes any unreferenced FD immediately.
func (c *ImmutableReadCache) EvictPath(relPath string) {
	if c == nil || relPath == "" {
		return
	}
	var closers []func() error
	defer func() {
		for _, fn := range closers {
			_ = fn()
		}
	}()
	func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.evictEpoch++
		c.evictPathLocked(relPath, &closers)
		c.updateGaugesLocked()
	}()
}

// BeginEvictPath marks relPath as retiring, evicts every cached object or open
// reader referencing relPath, and returns a finish callback to invoke after
// physical unlink completes. While relPath is retiring, cache misses skip LRU
// admission so an FD opened between eviction and os.Remove is never cached, and
// finish bumps evictEpoch again so any open started before unlink completed
// cannot be admitted afterwards.
func (c *ImmutableReadCache) BeginEvictPath(relPath string) func() {
	if c == nil || relPath == "" {
		return func() {}
	}
	c.beginEvictPath(relPath)
	var once sync.Once
	return func() {
		once.Do(func() { c.endEvictPath(relPath) })
	}
}

func (c *ImmutableReadCache) beginEvictPath(relPath string) (entered bool) {
	if c == nil || relPath == "" {
		return false
	}
	completed := false
	var closers []func() error
	defer func() {
		for _, fn := range closers {
			_ = fn()
		}
		if entered && !completed {
			c.endEvictPath(relPath)
		}
	}()
	func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed {
			return
		}
		if c.retiringPaths == nil {
			c.retiringPaths = make(map[string]int)
		}
		c.retiringPaths[relPath]++
		c.evictEpoch++
		entered = true
		c.evictPathLocked(relPath, &closers)
		c.updateGaugesLocked()
	}()
	if !entered {
		return false
	}
	completed = true
	return true
}

func (c *ImmutableReadCache) endEvictPath(relPath string) {
	if c == nil || relPath == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.evictEpoch++
	if n := c.retiringPaths[relPath]; n <= 1 {
		delete(c.retiringPaths, relPath)
	} else {
		c.retiringPaths[relPath] = n - 1
	}
}

func (c *ImmutableReadCache) evictPathLocked(relPath string, closers *[]func() error) {
	if keys := c.metaByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.metaEntries[k]; ok {
				c.removeMetaElemLocked(elem)
			}
		}
		delete(c.metaByPath, relPath)
	}
	if keys := c.sysByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.sysEntries[k]; ok {
				c.removeSysElemLocked(elem)
			}
		}
		delete(c.sysByPath, relPath)
	}
	if keys := c.accByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.accEntries[k]; ok {
				if fn := c.removeAccElemLocked(elem); fn != nil {
					*closers = append(*closers, fn)
				}
			}
		}
		delete(c.accByPath, relPath)
	}
	func() {
		c.accPageMu.Lock()
		defer c.accPageMu.Unlock()
		c.accDirPages.evictPath(relPath)
		c.accLeafPages.evictPath(relPath)
	}()
	if keys := c.storByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.storEntries[k]; ok {
				if fn := c.removeStorElemLocked(elem); fn != nil {
					*closers = append(*closers, fn)
				}
			}
		}
		delete(c.storByPath, relPath)
	}
	func() {
		c.storPageMu.Lock()
		defer c.storPageMu.Unlock()
		c.storDirPages.evictPath(relPath)
		c.storLeafPages.evictPath(relPath)
	}()
	if keys := c.auxByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.auxEntries[k]; ok {
				if fn := c.removeAuxElemLocked(elem); fn != nil {
					*closers = append(*closers, fn)
				}
			}
		}
		delete(c.auxByPath, relPath)
	}
	func() {
		c.auxPageMu.Lock()
		defer c.auxPageMu.Unlock()
		c.auxDirPages.evictPath(relPath)
		c.auxLeafPages.evictPath(relPath)
	}()
	if keys := c.kvByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.kvEntries[k]; ok {
				if fn := c.removeKVElemLocked(elem); fn != nil {
					*closers = append(*closers, fn)
				}
			}
		}
		delete(c.kvByPath, relPath)
	}
	if keys := c.segByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.segEntries[k]; ok {
				if fn := c.removeSegElemLocked(elem); fn != nil {
					*closers = append(*closers, fn)
				}
			}
		}
		delete(c.segByPath, relPath)
	}
	if keys := c.evLogByPath[relPath]; len(keys) > 0 {
		for k := range keys {
			if elem, ok := c.evLogEntries[k]; ok {
				if fn := c.removeEvLogElemLocked(elem); fn != nil {
					*closers = append(*closers, fn)
				}
			}
		}
		delete(c.evLogByPath, relPath)
	}
}

// PruneToManifest evicts every cached entry whose exact manifest identity is no
// longer active in manifest and closes unreferenced FDs immediately.
func (c *ImmutableReadCache) PruneToManifest(manifest *Manifest) {
	if c == nil {
		return
	}
	var (
		activeMeta  map[immutableMetadataRoutingKey]struct{}
		activeSys   map[immutableSystemRoutingKey]struct{}
		activeAcc   map[immutableAccountRoutingKey]struct{}
		activeStor  map[immutableAccountRoutingKey]struct{}
		activeAux   map[immutableAccountRoutingKey]struct{}
		activeKV    map[immutableAccessorKey]struct{}
		activeSeg   map[immutableAccessorKey]struct{}
		activeEvLog map[immutableAccessorKey]struct{}
	)
	if manifest != nil {
		var hasMeta, hasSys, hasAcc, hasStor, hasAux, hasKV, hasSeg, hasEvLog bool
		empty := false
		func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			hasMeta = len(c.metaEntries) > 0
			hasSys = len(c.sysEntries) > 0
			hasAccPages := func() bool {
				c.accPageMu.Lock()
				defer c.accPageMu.Unlock()
				return (c.accDirPages != nil && len(c.accDirPages.items) > 0) || (c.accLeafPages != nil && len(c.accLeafPages.items) > 0)
			}()
			hasStorPages := func() bool {
				c.storPageMu.Lock()
				defer c.storPageMu.Unlock()
				return (c.storDirPages != nil && len(c.storDirPages.items) > 0) || (c.storLeafPages != nil && len(c.storLeafPages.items) > 0)
			}()
			hasAuxPages := func() bool {
				c.auxPageMu.Lock()
				defer c.auxPageMu.Unlock()
				return (c.auxDirPages != nil && len(c.auxDirPages.items) > 0) || (c.auxLeafPages != nil && len(c.auxLeafPages.items) > 0)
			}()
			hasAcc = len(c.accEntries) > 0 || hasAccPages
			hasStor = len(c.storEntries) > 0 || hasStorPages
			hasAux = len(c.auxEntries) > 0 || hasAuxPages
			hasKV = len(c.kvEntries) > 0
			hasSeg = len(c.segEntries) > 0
			hasEvLog = len(c.evLogEntries) > 0
			if !hasMeta && !hasSys && !hasAcc && !hasStor && !hasAux && !hasKV && !hasSeg && !hasEvLog {
				// Advance evictEpoch even when maps are empty so concurrent in-flight
				// opens for segments dropped from manifest skip LRU admission.
				c.evictEpoch++
				empty = true
			}
		}()
		if empty {
			return
		}
		if hasMeta {
			activeMeta = make(map[immutableMetadataRoutingKey]struct{})
		}
		if hasSys {
			activeSys = make(map[immutableSystemRoutingKey]struct{})
		}
		if hasAcc {
			activeAcc = make(map[immutableAccountRoutingKey]struct{})
		}
		if hasStor {
			activeStor = make(map[immutableAccountRoutingKey]struct{})
		}
		if hasAux {
			activeAux = make(map[immutableAccountRoutingKey]struct{})
		}
		if hasKV {
			activeKV = make(map[immutableAccessorKey]struct{})
		}
		if hasSeg {
			activeSeg = make(map[immutableAccessorKey]struct{})
		}
		if hasEvLog {
			activeEvLog = make(map[immutableAccessorKey]struct{})
		}
		for _, ref := range manifest.Segments {
			switch ref.Kind {
			case SegmentMetadataHistoryRouting:
				if hasMeta {
					activeMeta[makeImmutableMetadataRoutingKey(ref)] = struct{}{}
				}
			case SegmentSmallSystemHistoryRouting, SegmentSystemHistoryRouting:
				if hasSys {
					activeSys[makeImmutableSystemRoutingKey(ref)] = struct{}{}
				}
			case SegmentAccountHistoryRouting:
				if hasAcc {
					activeAcc[makeImmutableAccountRoutingKey(ref)] = struct{}{}
				}
			case SegmentStorageHistoryRouting:
				if hasStor {
					activeStor[makeImmutableAccountRoutingKey(ref)] = struct{}{}
				}
			case SegmentAuxiliaryKVHistoryRouting:
				if hasAux {
					activeAux[makeImmutableAccountRoutingKey(ref)] = struct{}{}
				}
			case SegmentAccessor:
				if hasKV && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
					activeKV[makeImmutableAccessorKey(ref)] = struct{}{}
				}
			case SegmentHistory:
				if hasSeg && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
					activeSeg[makeImmutableAccessorKey(ref)] = struct{}{}
				}
			case SegmentEventLog:
				if hasEvLog {
					activeEvLog[makeImmutableAccessorKey(ref)] = struct{}{}
				}
			}
		}
	}

	var closers []func() error
	defer func() {
		for _, fn := range closers {
			_ = fn()
		}
	}()
	func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.evictEpoch++
		for k, elem := range c.metaEntries {
			if _, ok := activeMeta[k]; !ok {
				c.removeMetaElemLocked(elem)
			}
		}
		for k, elem := range c.sysEntries {
			if _, ok := activeSys[k]; !ok {
				c.removeSysElemLocked(elem)
			}
		}
		for k, elem := range c.accEntries {
			if _, ok := activeAcc[k]; !ok {
				if fn := c.removeAccElemLocked(elem); fn != nil {
					closers = append(closers, fn)
				}
			}
		}
		func() {
			c.accPageMu.Lock()
			defer c.accPageMu.Unlock()
			c.accDirPages.retainShards(activeAcc)
			c.accLeafPages.retainShards(activeAcc)
		}()
		for k, elem := range c.storEntries {
			if _, ok := activeStor[k]; !ok {
				if fn := c.removeStorElemLocked(elem); fn != nil {
					closers = append(closers, fn)
				}
			}
		}
		func() {
			c.storPageMu.Lock()
			defer c.storPageMu.Unlock()
			c.storDirPages.retainShards(activeStor)
			c.storLeafPages.retainShards(activeStor)
		}()
		for k, elem := range c.auxEntries {
			if _, ok := activeAux[k]; !ok {
				if fn := c.removeAuxElemLocked(elem); fn != nil {
					closers = append(closers, fn)
				}
			}
		}
		func() {
			c.auxPageMu.Lock()
			defer c.auxPageMu.Unlock()
			c.auxDirPages.retainShards(activeAux)
			c.auxLeafPages.retainShards(activeAux)
		}()
		for k, elem := range c.kvEntries {
			if _, ok := activeKV[k]; !ok {
				if fn := c.removeKVElemLocked(elem); fn != nil {
					closers = append(closers, fn)
				}
			}
		}
		for k, elem := range c.segEntries {
			if _, ok := activeSeg[k]; !ok {
				if fn := c.removeSegElemLocked(elem); fn != nil {
					closers = append(closers, fn)
				}
			}
		}
		for k, elem := range c.evLogEntries {
			if _, ok := activeEvLog[k]; !ok {
				if fn := c.removeEvLogElemLocked(elem); fn != nil {
					closers = append(closers, fn)
				}
			}
		}
		c.updateGaugesLocked()
	}()
}

func (c *ImmutableReadCache) updateGaugesLocked() {
	immutableCacheMetaBytes.Update(int64(c.metaBytes))
	immutableCacheSystemBytes.Update(int64(c.sysBytes))
	immutableCacheAccountOpenFDs.Update(int64(len(c.accEntries)))
	immutableCacheStorageOpenFDs.Update(int64(len(c.storEntries)))
	immutableCacheAuxKVOpenFDs.Update(int64(len(c.auxEntries)))
	immutableCacheAccessorOpenFDs.Update(int64(len(c.kvEntries)))
	immutableCacheAccessorBytes.Update(int64(c.kvBytes))
	immutableCacheSegmentOpenFDs.Update(int64(len(c.segEntries)))
	immutableCacheSegmentBytes.Update(int64(c.segBytes))
	immutableCacheEventLogOpenFDs.Update(int64(len(c.evLogEntries)))
	immutableCacheEventLogBytes.Update(int64(c.evLogBytes))
	immutableCacheEventLogRetiredBytes.Update(int64(c.evLogRetiredBytes))
}

func (c *ImmutableReadCache) recordEvictionLocked() {
	c.statsEvictions.Add(1)
	immutableCacheEvictions.Inc(1)
}

// --- Metadata history routing page cache ---

func makeImmutableMetadataRoutingKey(ref SegmentRef) immutableMetadataRoutingKey {
	return immutableMetadataRoutingKey{
		path:      ref.Path,
		size:      ref.Size,
		checksum:  ref.Checksum,
		rows:      ref.Rows,
		fromTxNum: ref.FromTxNum,
		toTxNum:   ref.ToTxNum,
	}
}

func metadataRoutingEntryCharge(ref SegmentRef) int {
	charge := int(ref.Size) + 256 + int(ref.Rows)*96
	if charge < 256 {
		charge = 256
	}
	return charge
}

func (c *ImmutableReadCache) hasMetadataRouting(ref SegmentRef) bool {
	if c == nil || c.cfg.MetadataRoutingMaxBytes <= 0 {
		return false
	}
	key := makeImmutableMetadataRoutingKey(ref)
	c.mu.Lock()
	_, ok := c.metaEntries[key]
	c.mu.Unlock()
	return ok
}

func (c *ImmutableReadCache) currentEvictEpoch() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	epoch := c.evictEpoch
	c.mu.Unlock()
	return epoch
}

func (c *ImmutableReadCache) getMetadataRouting(ref SegmentRef) (map[[32]byte]metadataSourceFilter, uint64, bool) {
	if c == nil || c.cfg.MetadataRoutingMaxBytes <= 0 {
		return nil, 0, false
	}
	key := makeImmutableMetadataRoutingKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := c.metaEntries[key]; ok {
			c.metaLRU.MoveToFront(elem)
			rows := elem.Value.(*immutableMetadataRoutingEntry).rows
			c.mu.Unlock()
			c.statsMetaHits.Add(1)
			immutableCacheMetaHits.Inc(1)
			return rows, openEpoch, true
		}
	}
	c.mu.Unlock()
	c.statsMetaMisses.Add(1)
	immutableCacheMetaMisses.Inc(1)
	return nil, openEpoch, false
}

func (c *ImmutableReadCache) putMetadataRouting(ref SegmentRef, rows map[[32]byte]metadataSourceFilter, openEpoch uint64) {
	if c == nil || c.cfg.MetadataRoutingMaxBytes <= 0 || rows == nil {
		return
	}
	charge := metadataRoutingEntryCharge(ref)
	if charge > c.cfg.MetadataRoutingMaxBytes {
		return
	}
	key := makeImmutableMetadataRoutingKey(ref)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		return
	}
	if elem, exists := c.metaEntries[key]; exists {
		c.metaLRU.MoveToFront(elem)
		return
	}
	for c.metaBytes+charge > c.cfg.MetadataRoutingMaxBytes && c.metaLRU.Len() > 0 {
		c.removeMetaElemLocked(c.metaLRU.Back())
		c.recordEvictionLocked()
	}
	entry := &immutableMetadataRoutingEntry{key: key, rows: rows, charge: charge}
	elem := c.metaLRU.PushFront(entry)
	c.metaEntries[key] = elem
	c.metaBytes += charge
	set := c.metaByPath[key.path]
	if set == nil {
		set = make(map[immutableMetadataRoutingKey]struct{})
		c.metaByPath[key.path] = set
	}
	set[key] = struct{}{}
	immutableCacheMetaBytes.Update(int64(c.metaBytes))
}

func (c *ImmutableReadCache) removeMetaElemLocked(elem *list.Element) {
	entry := elem.Value.(*immutableMetadataRoutingEntry)
	c.metaLRU.Remove(elem)
	delete(c.metaEntries, entry.key)
	c.metaBytes -= entry.charge
	if set := c.metaByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.metaByPath, entry.key.path)
		}
	}
}

// --- Small-system & broad system history routing cache ---

func makeImmutableSystemRoutingKey(ref SegmentRef) immutableSystemRoutingKey {
	return immutableSystemRoutingKey{
		kind:      ref.Kind,
		path:      ref.Path,
		size:      ref.Size,
		checksum:  ref.Checksum,
		rows:      ref.Rows,
		fromTxNum: ref.FromTxNum,
		toTxNum:   ref.ToTxNum,
	}
}

func systemHistoryRoutingCharge(decoded *systemHistoryRouting) int {
	if decoded == nil {
		return 0
	}
	charge := len(decoded.sources)*128 + len(decoded.keys)*256
	for key, members := range decoded.keys {
		charge += len(key) + len(members)
	}
	if charge < 256 {
		charge = 256
	}
	return charge
}

func (c *ImmutableReadCache) loadSmallSystemRouting(ctx context.Context, dir string, ref SegmentRef) (*systemHistoryRouting, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if c == nil || c.cfg.SystemRoutingMaxBytes <= 0 {
		return readSmallSystemHistoryRouting(ctx, dir, ref)
	}
	key := makeImmutableSystemRoutingKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := c.sysEntries[key]; ok {
			entry := elem.Value.(*immutableSystemRoutingEntry)
			if entry.decoded != nil {
				c.sysLRU.MoveToFront(elem)
				decoded := entry.decoded
				c.mu.Unlock()
				c.statsSysHits.Add(1)
				immutableCacheSystemHits.Inc(1)
				return decoded, nil
			}
		}
	}
	c.mu.Unlock()
	c.statsSysMisses.Add(1)
	immutableCacheSystemMisses.Inc(1)

	decoded, err := readSmallSystemHistoryRouting(ctx, dir, ref)
	if err != nil || decoded == nil {
		return decoded, err
	}
	c.putSystemRoutingDecoded(key, decoded, openEpoch)
	return decoded, nil
}

func (c *ImmutableReadCache) loadSystemRoutingForKeys(ctx context.Context, dir string, ref SegmentRef, wanted map[string]bool) (*systemHistoryRouting, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if c == nil || c.cfg.SystemRoutingMaxBytes <= 0 {
		return readSystemHistoryRoutingSelected(ctx, dir, ref, wanted)
	}
	key := makeImmutableSystemRoutingKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	var cachedIndexed *systemHistoryRoutingIndex
	var cachedRaw []byte
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := c.sysEntries[key]; ok {
			entry := elem.Value.(*immutableSystemRoutingEntry)
			c.sysLRU.MoveToFront(elem)
			if entry.decoded != nil {
				decoded := entry.decoded
				c.mu.Unlock()
				c.statsSysHits.Add(1)
				immutableCacheSystemHits.Inc(1)
				return decoded, nil
			}
			cachedIndexed = entry.indexed
			cachedRaw = entry.raw
		}
	}
	c.mu.Unlock()

	if cachedIndexed != nil && wanted != nil {
		c.statsSysHits.Add(1)
		immutableCacheSystemHits.Inc(1)
		return cachedIndexed.selectKeys(ctx, wanted)
	}

	if cachedRaw != nil {
		c.statsSysHits.Add(1)
		immutableCacheSystemHits.Inc(1)
		if wanted == nil {
			decoded, err := decodeHistoryRoutingFamilySelected(ctx, cachedRaw, ref, false, nil)
			if err != nil {
				return nil, err
			}
			c.putSystemRoutingDecoded(key, decoded, openEpoch)
			return decoded, nil
		}
		decoded, idx, err := decodeHistoryRoutingFamilyIndexed(ctx, cachedRaw, ref, false, wanted)
		if err != nil {
			return nil, err
		}
		c.putSystemRoutingIndexed(key, idx, openEpoch)
		return decoded, nil
	}

	c.statsSysMisses.Add(1)
	immutableCacheSystemMisses.Inc(1)
	if ref.Kind != SegmentSystemHistoryRouting || ref.normalizedDataset() != SegmentDatasetStateDomainChange || ref.Size < systemHistoryRoutingHeaderSize || ref.Size > systemHistoryRoutingMaxBytes {
		return nil, errors.New("snapshots: invalid system history routing reference")
	}
	if err := validateSegmentRef(ref); err != nil {
		return nil, err
	}
	data, _, err := readSystemHistoryRoutingBytes(ctx, dir, ref)
	if err != nil {
		return nil, err
	}
	// For compact broad routing files (<= 4 MiB), decode once in full so every
	// subsequent query gets an O(1) map hit; for larger files, retain the
	// authenticated raw bytes plus a compact stride-16 offset index so selected
	// queries resolve in O(log K) without rescanning up to 64 MiB.
	if wanted == nil || len(data) <= immutableSystemRoutingFullDecodeMaxBytes {
		decoded, err := decodeHistoryRoutingFamilySelected(ctx, data, ref, false, nil)
		if err != nil {
			return nil, err
		}
		if !c.putSystemRoutingDecoded(key, decoded, openEpoch) {
			if _, idx, idxErr := decodeHistoryRoutingFamilyIndexed(ctx, data, ref, false, map[string]bool{}); idxErr == nil && c.putSystemRoutingIndexed(key, idx, openEpoch) {
				return decoded, nil
			}
			c.putSystemRoutingRaw(key, data, openEpoch)
		}
		return decoded, nil
	}
	decoded, idx, err := decodeHistoryRoutingFamilyIndexed(ctx, data, ref, false, wanted)
	if err != nil {
		return nil, err
	}
	if !c.putSystemRoutingIndexed(key, idx, openEpoch) {
		c.putSystemRoutingRaw(key, data, openEpoch)
	}
	return decoded, nil
}

func (c *ImmutableReadCache) putSystemRoutingDecoded(key immutableSystemRoutingKey, decoded *systemHistoryRouting, openEpoch uint64) bool {
	if c == nil || c.cfg.SystemRoutingMaxBytes <= 0 || decoded == nil {
		return false
	}
	charge := systemHistoryRoutingCharge(decoded)
	if charge > c.cfg.SystemRoutingMaxBytes {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		return false
	}
	if elem, exists := c.sysEntries[key]; exists {
		c.removeSysElemLocked(elem)
	}
	for c.sysBytes+charge > c.cfg.SystemRoutingMaxBytes && c.sysLRU.Len() > 0 {
		c.removeSysElemLocked(c.sysLRU.Back())
		c.recordEvictionLocked()
	}
	entry := &immutableSystemRoutingEntry{key: key, decoded: decoded, charge: charge}
	elem := c.sysLRU.PushFront(entry)
	c.sysEntries[key] = elem
	c.sysBytes += charge
	set := c.sysByPath[key.path]
	if set == nil {
		set = make(map[immutableSystemRoutingKey]struct{})
		c.sysByPath[key.path] = set
	}
	set[key] = struct{}{}
	immutableCacheSystemBytes.Update(int64(c.sysBytes))
	return true
}

func systemHistoryRoutingIndexCharge(idx *systemHistoryRoutingIndex) int {
	if idx == nil {
		return 0
	}
	charge := len(idx.raw) + len(idx.sources)*32 + len(idx.columns)*64 + len(idx.blockOffsets)*4 + 256
	if charge < 256 {
		charge = 256
	}
	return charge
}

func (c *ImmutableReadCache) putSystemRoutingIndexed(key immutableSystemRoutingKey, idx *systemHistoryRoutingIndex, openEpoch uint64) bool {
	if c == nil || c.cfg.SystemRoutingMaxBytes <= 0 || idx == nil || len(idx.raw) == 0 {
		return false
	}
	charge := systemHistoryRoutingIndexCharge(idx)
	if charge > c.cfg.SystemRoutingMaxBytes {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		return false
	}
	if elem, exists := c.sysEntries[key]; exists {
		existing := elem.Value.(*immutableSystemRoutingEntry)
		if existing.decoded != nil {
			c.sysLRU.MoveToFront(elem)
			return true
		}
		c.removeSysElemLocked(elem)
	}
	for c.sysBytes+charge > c.cfg.SystemRoutingMaxBytes && c.sysLRU.Len() > 0 {
		c.removeSysElemLocked(c.sysLRU.Back())
		c.recordEvictionLocked()
	}
	entry := &immutableSystemRoutingEntry{key: key, indexed: idx, raw: idx.raw, charge: charge}
	elem := c.sysLRU.PushFront(entry)
	c.sysEntries[key] = elem
	c.sysBytes += charge
	set := c.sysByPath[key.path]
	if set == nil {
		set = make(map[immutableSystemRoutingKey]struct{})
		c.sysByPath[key.path] = set
	}
	set[key] = struct{}{}
	immutableCacheSystemBytes.Update(int64(c.sysBytes))
	return true
}

func (c *ImmutableReadCache) putSystemRoutingRaw(key immutableSystemRoutingKey, raw []byte, openEpoch uint64) bool {
	if c == nil || c.cfg.SystemRoutingMaxBytes <= 0 || len(raw) == 0 {
		return false
	}
	charge := len(raw) + 256
	if charge > c.cfg.SystemRoutingMaxBytes {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		return false
	}
	if elem, exists := c.sysEntries[key]; exists {
		existing := elem.Value.(*immutableSystemRoutingEntry)
		if existing.decoded != nil {
			c.sysLRU.MoveToFront(elem)
			return true
		}
		c.removeSysElemLocked(elem)
	}
	for c.sysBytes+charge > c.cfg.SystemRoutingMaxBytes && c.sysLRU.Len() > 0 {
		c.removeSysElemLocked(c.sysLRU.Back())
		c.recordEvictionLocked()
	}
	entry := &immutableSystemRoutingEntry{key: key, raw: raw, charge: charge}
	elem := c.sysLRU.PushFront(entry)
	c.sysEntries[key] = elem
	c.sysBytes += charge
	set := c.sysByPath[key.path]
	if set == nil {
		set = make(map[immutableSystemRoutingKey]struct{})
		c.sysByPath[key.path] = set
	}
	set[key] = struct{}{}
	immutableCacheSystemBytes.Update(int64(c.sysBytes))
	return true
}

func (c *ImmutableReadCache) removeSysElemLocked(elem *list.Element) {
	entry := elem.Value.(*immutableSystemRoutingEntry)
	c.sysLRU.Remove(elem)
	delete(c.sysEntries, entry.key)
	c.sysBytes -= entry.charge
	if set := c.sysByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.sysByPath, entry.key.path)
		}
	}
}

// --- Account history routing shared reader + bounded verified 4KiB page cache ---

type immutableAccountPageKey struct {
	shard immutableAccountRoutingKey
	index uint64
}

type accountRoutingPageLRUEntry struct {
	key immutableAccountPageKey
	raw []byte
}

type accountRoutingPageLRU struct {
	cap   int
	order *list.List
	items map[immutableAccountPageKey]*list.Element
}

func newAccountRoutingPageLRU(cap int) *accountRoutingPageLRU {
	if cap < 1 {
		cap = 1
	}
	return &accountRoutingPageLRU{
		cap:   cap,
		order: list.New(),
		items: make(map[immutableAccountPageKey]*list.Element, min(cap, 256)),
	}
}

func (l *accountRoutingPageLRU) get(key immutableAccountPageKey) ([]byte, bool) {
	elem, ok := l.items[key]
	if !ok {
		return nil, false
	}
	l.order.MoveToFront(elem)
	return elem.Value.(*accountRoutingPageLRUEntry).raw, true
}

func (l *accountRoutingPageLRU) put(key immutableAccountPageKey, raw []byte) {
	if elem, ok := l.items[key]; ok {
		l.order.MoveToFront(elem)
		return
	}
	if l.order.Len() >= l.cap {
		back := l.order.Back()
		l.order.Remove(back)
		delete(l.items, back.Value.(*accountRoutingPageLRUEntry).key)
	}
	elem := l.order.PushFront(&accountRoutingPageLRUEntry{key: key, raw: raw})
	l.items[key] = elem
}

func (l *accountRoutingPageLRU) reset() {
	l.order.Init()
	clear(l.items)
}

func (l *accountRoutingPageLRU) evictPath(relPath string) {
	if l == nil || len(l.items) == 0 || relPath == "" {
		return
	}
	for elem := l.order.Front(); elem != nil; {
		next := elem.Next()
		entry := elem.Value.(*accountRoutingPageLRUEntry)
		if entry.key.shard.path == relPath {
			l.order.Remove(elem)
			delete(l.items, entry.key)
		}
		elem = next
	}
}

func (l *accountRoutingPageLRU) retainShards(active map[immutableAccountRoutingKey]struct{}) {
	if l == nil || len(l.items) == 0 {
		return
	}
	if len(active) == 0 {
		l.reset()
		return
	}
	for elem := l.order.Front(); elem != nil; {
		next := elem.Next()
		entry := elem.Value.(*accountRoutingPageLRUEntry)
		if _, ok := active[entry.key.shard]; !ok {
			l.order.Remove(elem)
			delete(l.items, entry.key)
		}
		elem = next
	}
}

// putRoutingPageIfLive inserts a validated routing page only if the parent
// cache is still open, the owning descriptor entry has not been retired, and
// its path is not currently retiring. Acquires c.mu -> pageMu matching Close()
// and evictPathLocked lock ordering.
func (c *ImmutableReadCache) putRoutingPageIfLive(entryRetired *bool, pageMu *sync.Mutex, lru *accountRoutingPageLRU, key immutableAccountPageKey, page []byte) {
	c.mu.Lock()
	if c.closed || *entryRetired || c.retiringPaths[key.shard.path] > 0 {
		c.mu.Unlock()
		return
	}
	pageMu.Lock()
	lru.put(key, page)
	pageMu.Unlock()
	c.mu.Unlock()
}

type cachedAccountRouting struct {
	key      immutableAccountRoutingKey
	file     *os.File
	metadata *accountRoutingMetadata
	parent   *ImmutableReadCache

	// Guarded by parent.mu:
	refs    int
	retired bool
	closed  bool
}

func (r *cachedAccountRouting) directory(ctx context.Context, index uint64) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.directories {
		return nil, errAccountRoutingCorrupt
	}
	pageKey := immutableAccountPageKey{shard: r.key, index: index}
	r.parent.accPageMu.Lock()
	if page, ok := r.parent.accDirPages.get(pageKey); ok {
		r.parent.accPageMu.Unlock()
		r.parent.statsAccPageHits.Add(1)
		return page, nil
	}
	r.parent.accPageMu.Unlock()
	r.parent.statsAccPageMisses.Add(1)
	page := make([]byte, accountRoutingPageBytes)
	off := h.metadataBytes() + index*accountRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	expected := r.metadata.rootEntry(index)
	sum := sha256.Sum256(page)
	if !bytes.Equal(sum[:], expected[21:]) || !bytes.Equal(page[:21], expected[:21]) {
		return nil, errAccountRoutingCorrupt
	}
	n := min(uint64(accountRoutingDirectoryEntries), h.pages-index*accountRoutingDirectoryEntries)
	var previous []byte
	for i := uint64(0); i < n; i++ {
		key := page[i*accountRoutingDirectoryEntryBytes : i*accountRoutingDirectoryEntryBytes+21]
		if !accountRoutingKey(key) || previous != nil && bytes.Compare(previous, key) >= 0 {
			return nil, errAccountRoutingCorrupt
		}
		previous = key
	}
	if !allZeroRoutingBytes(page[n*accountRoutingDirectoryEntryBytes:]) || index+1 < h.directories && bytes.Compare(previous, r.metadata.rootEntry(index + 1)[:21]) >= 0 {
		return nil, errAccountRoutingCorrupt
	}
	r.parent.putRoutingPageIfLive(&r.retired, &r.parent.accPageMu, r.parent.accDirPages, pageKey, page)
	return page, nil
}

func (r *cachedAccountRouting) page(ctx context.Context, index uint64) ([]byte, error) {
	return r.pageWithDir(ctx, index, nil)
}

func (r *cachedAccountRouting) pageWithDir(ctx context.Context, index uint64, dir []byte) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.pages {
		return nil, errAccountRoutingCorrupt
	}
	pageKey := immutableAccountPageKey{shard: r.key, index: index}
	r.parent.accPageMu.Lock()
	if page, ok := r.parent.accLeafPages.get(pageKey); ok {
		r.parent.accPageMu.Unlock()
		r.parent.statsAccPageHits.Add(1)
		return page, nil
	}
	r.parent.accPageMu.Unlock()
	r.parent.statsAccPageMisses.Add(1)
	if len(dir) != accountRoutingPageBytes {
		var err error
		dir, err = r.directory(ctx, index/accountRoutingDirectoryEntries)
		if err != nil {
			return nil, err
		}
	}
	page := make([]byte, accountRoutingPageBytes)
	off := h.metadataBytes() + h.directories*accountRoutingPageBytes + index*accountRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateAccountRoutingDataPage(r.metadata, dir, index, page); err != nil {
		return nil, err
	}
	r.parent.putRoutingPageIfLive(&r.retired, &r.parent.accPageMu, r.parent.accLeafPages, pageKey, page)
	return page, nil
}

func (r *cachedAccountRouting) lookup(ctx context.Context, key []byte) (uint64, uint64, bool, error) {
	return lookupAccountRoutingInMetaAndPagesWithDir(ctx, r.metadata, r.directory, r.pageWithDir, key)
}

type accountHistoryRoutingLookup interface {
	coveredSource(id [32]byte) bool
	coveredSourceIndex(id [32]byte) (uint16, bool)
	lookup(ctx context.Context, key []byte) (bound uint64, mask uint64, found bool, err error)
	Close() error
}

type borrowedAccountRouting struct {
	cache  *ImmutableReadCache
	entry  *cachedAccountRouting
	closed atomic.Bool
}

func (b *borrowedAccountRouting) coveredSource(id [32]byte) bool {
	_, ok := b.coveredSourceIndex(id)
	return ok
}

func (b *borrowedAccountRouting) coveredSourceIndex(id [32]byte) (uint16, bool) {
	if b == nil || b.entry == nil || b.entry.metadata == nil {
		return 0, false
	}
	idx, ok := b.entry.metadata.covered[id]
	return idx, ok
}

func (b *borrowedAccountRouting) lookup(ctx context.Context, key []byte) (uint64, uint64, bool, error) {
	if b == nil || b.entry == nil || b.closed.Load() {
		return 0, 0, false, os.ErrClosed
	}
	return b.entry.lookup(ctx, key)
}

func (b *borrowedAccountRouting) Close() error {
	if b == nil || b.entry == nil || !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	return b.cache.releaseAccountRouting(b.entry)
}

func makeImmutableAccountRoutingKey(ref SegmentRef) immutableAccountRoutingKey {
	return immutableAccountRoutingKey{
		path:       ref.Path,
		size:       ref.Size,
		lookupRoot: ref.LookupRoot,
		rows:       ref.Rows,
		fromTxNum:  ref.FromTxNum,
		toTxNum:    ref.ToTxNum,
	}
}

func (c *ImmutableReadCache) acquireAccountRouting(ctx context.Context, dir string, ref SegmentRef) (accountHistoryRoutingLookup, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if c == nil || c.cfg.AccountRoutingPageBytes <= 0 {
		return openAccountHistoryRouting(ctx, dir, ref)
	}
	key := makeImmutableAccountRoutingKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := c.accEntries[key]; ok {
			entry := elem.Value.(*cachedAccountRouting)
			if !entry.retired {
				entry.refs++
				c.accLRU.MoveToFront(elem)
				c.mu.Unlock()
				c.statsAccHits.Add(1)
				immutableCacheAccountHits.Inc(1)
				return &borrowedAccountRouting{cache: c, entry: entry}, nil
			}
		}
	}
	c.mu.Unlock()

	c.statsAccMisses.Add(1)
	immutableCacheAccountMisses.Inc(1)
	opened, err := openAccountHistoryRouting(ctx, dir, ref)
	if err != nil {
		return nil, err
	}

	var closers []func() error
	c.mu.Lock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		c.mu.Unlock()
		return opened, nil
	}
	if elem, ok := c.accEntries[key]; ok {
		existing := elem.Value.(*cachedAccountRouting)
		if !existing.retired {
			existing.refs++
			c.accLRU.MoveToFront(elem)
			c.mu.Unlock()
			_ = opened.Close()
			return &borrowedAccountRouting{cache: c, entry: existing}, nil
		}
	}
	for c.accLRU.Len() >= immutableAccountRoutingMaxOpenFiles {
		if fn := c.removeAccElemLocked(c.accLRU.Back()); fn != nil {
			closers = append(closers, fn)
		}
		c.recordEvictionLocked()
	}
	entry := &cachedAccountRouting{
		key:      key,
		file:     opened.file,
		metadata: opened.metadata,
		parent:   c,
		refs:     1,
	}
	// Ownership of opened.file moved into entry.
	opened.file = nil
	elem := c.accLRU.PushFront(entry)
	c.accEntries[key] = elem
	set := c.accByPath[key.path]
	if set == nil {
		set = make(map[immutableAccountRoutingKey]struct{})
		c.accByPath[key.path] = set
	}
	set[key] = struct{}{}
	immutableCacheAccountOpenFDs.Update(int64(len(c.accEntries)))
	c.mu.Unlock()

	for _, fn := range closers {
		_ = fn()
	}
	return &borrowedAccountRouting{cache: c, entry: entry}, nil
}

func (c *ImmutableReadCache) releaseAccountRouting(entry *cachedAccountRouting) error {
	var closeFn func() error
	c.mu.Lock()
	entry.refs--
	if entry.refs <= 0 && entry.retired && !entry.closed {
		entry.closed = true
		if entry.file != nil {
			closeFn = entry.file.Close
		}
	}
	c.mu.Unlock()
	if closeFn != nil {
		return closeFn()
	}
	return nil
}

func (c *ImmutableReadCache) retireAccountLocked(entry *cachedAccountRouting) func() error {
	entry.retired = true
	if entry.refs == 0 && !entry.closed {
		entry.closed = true
		if entry.file != nil {
			return entry.file.Close
		}
	}
	return nil
}

func (c *ImmutableReadCache) removeAccElemLocked(elem *list.Element) func() error {
	entry := elem.Value.(*cachedAccountRouting)
	c.accLRU.Remove(elem)
	delete(c.accEntries, entry.key)
	if set := c.accByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.accByPath, entry.key.path)
		}
	}
	return c.retireAccountLocked(entry)
}

// --- Hashed history routing (storage & aux-KV) shared reader + bounded verified 4KiB page cache ---

type cachedHashedRouting struct {
	family     *hashedRoutingFamily
	key        immutableAccountRoutingKey
	file       *os.File
	metadata   *hashedRoutingMetadata
	parent     *ImmutableReadCache
	pageMu     *sync.Mutex
	dirPages   *accountRoutingPageLRU
	leafPages  *accountRoutingPageLRU
	pageHits   *atomic.Uint64
	pageMisses *atomic.Uint64

	// Guarded by parent.mu:
	refs    int
	retired bool
	closed  bool
}

func (r *cachedHashedRouting) directory(ctx context.Context, index uint64) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.directories {
		return nil, r.family.corruptErr
	}
	pageKey := immutableAccountPageKey{shard: r.key, index: index}
	r.pageMu.Lock()
	if page, ok := r.dirPages.get(pageKey); ok {
		r.pageMu.Unlock()
		r.pageHits.Add(1)
		return page, nil
	}
	r.pageMu.Unlock()
	r.pageMisses.Add(1)
	page := make([]byte, hashedRoutingPageBytes)
	off := h.metadataBytes() + index*hashedRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateHashedRoutingDirectoryPage(r.metadata, index, page, r.family.corruptErr); err != nil {
		return nil, err
	}
	r.parent.putRoutingPageIfLive(&r.retired, r.pageMu, r.dirPages, pageKey, page)
	return page, nil
}

func (r *cachedHashedRouting) page(ctx context.Context, index uint64) ([]byte, error) {
	return r.pageWithDir(ctx, index, nil)
}

func (r *cachedHashedRouting) pageWithDir(ctx context.Context, index uint64, dir []byte) ([]byte, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	h := r.metadata.header
	if index >= h.pages {
		return nil, r.family.corruptErr
	}
	pageKey := immutableAccountPageKey{shard: r.key, index: index}
	r.pageMu.Lock()
	if page, ok := r.leafPages.get(pageKey); ok {
		r.pageMu.Unlock()
		r.pageHits.Add(1)
		return page, nil
	}
	r.pageMu.Unlock()
	r.pageMisses.Add(1)
	if len(dir) != hashedRoutingPageBytes {
		var err error
		dir, err = r.directory(ctx, index/hashedRoutingDirectoryEntries)
		if err != nil {
			return nil, err
		}
	}
	page := make([]byte, hashedRoutingPageBytes)
	off := h.metadataBytes() + h.directories*hashedRoutingPageBytes + index*hashedRoutingPageBytes
	if _, err := (contextReaderAt{ctx: ctx, r: r.file}).ReadAt(page, int64(off)); err != nil {
		return nil, err
	}
	if err := validateHashedRoutingDataPage(r.metadata, dir, index, page, r.family.corruptErr); err != nil {
		return nil, err
	}
	r.parent.putRoutingPageIfLive(&r.retired, r.pageMu, r.leafPages, pageKey, page)
	return page, nil
}

func (r *cachedHashedRouting) lookup(ctx context.Context, keyHash [hashedRoutingKeyHashBytes]byte) (uint64, uint64, bool, error) {
	return lookupHashedRoutingInMetaAndPagesWithDir(ctx, r.metadata, r.directory, r.pageWithDir, keyHash, r.family.corruptErr)
}

type borrowedHashedRouting struct {
	cache  *ImmutableReadCache
	entry  *cachedHashedRouting
	closed atomic.Bool
}

func (b *borrowedHashedRouting) coveredSourceIndex(id [32]byte) (uint16, bool) {
	if b == nil || b.entry == nil || b.entry.metadata == nil {
		return 0, false
	}
	idx, ok := b.entry.metadata.sourceIndex[id]
	return idx, ok
}

func (b *borrowedHashedRouting) lookup(ctx context.Context, keyHash [hashedRoutingKeyHashBytes]byte) (uint64, uint64, bool, error) {
	if b == nil || b.entry == nil || b.closed.Load() {
		return 0, 0, false, os.ErrClosed
	}
	return b.entry.lookup(ctx, keyHash)
}

func (b *borrowedHashedRouting) Close() error {
	if b == nil || b.entry == nil || !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	return b.cache.releaseHashedRouting(b.entry)
}

func (c *ImmutableReadCache) acquireStorageRouting(ctx context.Context, dir string, ref SegmentRef) (storageHistoryRoutingLookup, error) {
	return c.acquireHashedRouting(ctx, &storageHistoryRoutingFamily, dir, ref)
}

func (c *ImmutableReadCache) acquireAuxKVRouting(ctx context.Context, dir string, ref SegmentRef) (auxKVHistoryRoutingLookup, error) {
	return c.acquireHashedRouting(ctx, &auxKVHistoryRoutingFamily, dir, ref)
}

func (c *ImmutableReadCache) acquireHashedRouting(ctx context.Context, family *hashedRoutingFamily, dir string, ref SegmentRef) (hashedRoutingLookup, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	var (
		pageBudget  int
		maxOpenFDs  int
		entries     map[immutableAccountRoutingKey]*list.Element
		lruList     *list.List
		byPath      map[string]map[immutableAccountRoutingKey]struct{}
		pageMu      *sync.Mutex
		dirPages    *accountRoutingPageLRU
		leafPages   *accountRoutingPageLRU
		statsHits   *atomic.Uint64
		statsMisses *atomic.Uint64
		pageHits    *atomic.Uint64
		pageMisses  *atomic.Uint64
		hitsMetric  *metrics.Counter
		missMetric  *metrics.Counter
		openGauge   *metrics.Gauge
		removeElem  func(*list.Element) func() error
	)
	if c != nil {
		switch family.kind {
		case SegmentAuxiliaryKVHistoryRouting:
			pageBudget = c.cfg.AuxKVRoutingPageBytes
			maxOpenFDs = immutableAuxKVRoutingMaxOpenFiles
			entries = c.auxEntries
			lruList = c.auxLRU
			byPath = c.auxByPath
			pageMu = &c.auxPageMu
			dirPages = c.auxDirPages
			leafPages = c.auxLeafPages
			statsHits = &c.statsAuxHits
			statsMisses = &c.statsAuxMisses
			pageHits = &c.statsAuxPageHits
			pageMisses = &c.statsAuxPageMisses
			hitsMetric = immutableCacheAuxKVHits
			missMetric = immutableCacheAuxKVMisses
			openGauge = immutableCacheAuxKVOpenFDs
			removeElem = c.removeAuxElemLocked
		default:
			pageBudget = c.cfg.StorageRoutingPageBytes
			maxOpenFDs = immutableStorageRoutingMaxOpenFiles
			entries = c.storEntries
			lruList = c.storLRU
			byPath = c.storByPath
			pageMu = &c.storPageMu
			dirPages = c.storDirPages
			leafPages = c.storLeafPages
			statsHits = &c.statsStorHits
			statsMisses = &c.statsStorMisses
			pageHits = &c.statsStorPageHits
			pageMisses = &c.statsStorPageMisses
			hitsMetric = immutableCacheStorageHits
			missMetric = immutableCacheStorageMisses
			openGauge = immutableCacheStorageOpenFDs
			removeElem = c.removeStorElemLocked
		}
	}
	if c == nil || pageBudget <= 0 {
		return family.open(ctx, dir, ref)
	}
	key := makeImmutableAccountRoutingKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := entries[key]; ok {
			entry := elem.Value.(*cachedHashedRouting)
			if !entry.retired {
				entry.refs++
				lruList.MoveToFront(elem)
				c.mu.Unlock()
				statsHits.Add(1)
				hitsMetric.Inc(1)
				return &borrowedHashedRouting{cache: c, entry: entry}, nil
			}
		}
	}
	c.mu.Unlock()

	statsMisses.Add(1)
	missMetric.Inc(1)
	opened, err := family.open(ctx, dir, ref)
	if err != nil {
		return nil, err
	}

	var closers []func() error
	c.mu.Lock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		c.mu.Unlock()
		return opened, nil
	}
	if elem, ok := entries[key]; ok {
		existing := elem.Value.(*cachedHashedRouting)
		if !existing.retired {
			existing.refs++
			lruList.MoveToFront(elem)
			c.mu.Unlock()
			_ = opened.Close()
			return &borrowedHashedRouting{cache: c, entry: existing}, nil
		}
	}
	for lruList.Len() >= maxOpenFDs {
		if fn := removeElem(lruList.Back()); fn != nil {
			closers = append(closers, fn)
		}
		c.recordEvictionLocked()
	}
	entry := &cachedHashedRouting{
		family:     family,
		key:        key,
		file:       opened.file,
		metadata:   opened.metadata,
		parent:     c,
		pageMu:     pageMu,
		dirPages:   dirPages,
		leafPages:  leafPages,
		pageHits:   pageHits,
		pageMisses: pageMisses,
		refs:       1,
	}
	opened.file = nil
	elem := lruList.PushFront(entry)
	entries[key] = elem
	set := byPath[key.path]
	if set == nil {
		set = make(map[immutableAccountRoutingKey]struct{})
		byPath[key.path] = set
	}
	set[key] = struct{}{}
	openGauge.Update(int64(len(entries)))
	c.mu.Unlock()

	for _, fn := range closers {
		_ = fn()
	}
	return &borrowedHashedRouting{cache: c, entry: entry}, nil
}

func (c *ImmutableReadCache) releaseHashedRouting(entry *cachedHashedRouting) error {
	var closeFn func() error
	c.mu.Lock()
	entry.refs--
	if entry.refs <= 0 && entry.retired && !entry.closed {
		entry.closed = true
		if entry.file != nil {
			closeFn = entry.file.Close
		}
	}
	c.mu.Unlock()
	if closeFn != nil {
		return closeFn()
	}
	return nil
}

func (c *ImmutableReadCache) retireHashedLocked(entry *cachedHashedRouting) func() error {
	entry.retired = true
	if entry.refs == 0 && !entry.closed {
		entry.closed = true
		if entry.file != nil {
			return entry.file.Close
		}
	}
	return nil
}

func (c *ImmutableReadCache) removeStorElemLocked(elem *list.Element) func() error {
	entry := elem.Value.(*cachedHashedRouting)
	c.storLRU.Remove(elem)
	delete(c.storEntries, entry.key)
	if set := c.storByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.storByPath, entry.key.path)
		}
	}
	return c.retireHashedLocked(entry)
}

func (c *ImmutableReadCache) removeAuxElemLocked(elem *list.Element) func() error {
	entry := elem.Value.(*cachedHashedRouting)
	c.auxLRU.Remove(elem)
	delete(c.auxEntries, entry.key)
	if set := c.auxByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.auxByPath, entry.key.path)
		}
	}
	return c.retireHashedLocked(entry)
}

// --- Hot .kv binary accessor reader cache (FD-bounded, ref-counted) ---

type cachedAccessorReader struct {
	key          immutableAccessorKey
	reader       historySegmentReader
	header       stateDomainChangeBinaryHeader
	logicalSize  uint64
	charge       int
	v6DictDigest atomic.Pointer[[sha256.Size]byte]

	// Guarded by parent.mu:
	refs    int
	retired bool
	closed  bool
}

type borrowedHistorySegmentReader struct {
	ctx    context.Context
	cache  *ImmutableReadCache
	entry  *cachedAccessorReader
	closed atomic.Bool
}

func (b *borrowedHistorySegmentReader) Name() string {
	if b == nil || b.entry == nil || b.entry.reader == nil {
		return ""
	}
	if named, ok := b.entry.reader.(interface{ Name() string }); ok {
		return named.Name()
	}
	return b.entry.key.path
}

func (b *borrowedHistorySegmentReader) ReadAt(p []byte, off int64) (int, error) {
	if err := contextError(b.ctx); err != nil {
		return 0, err
	}
	if b == nil || b.entry == nil || b.closed.Load() {
		return 0, os.ErrClosed
	}
	return b.entry.reader.ReadAt(p, off)
}

func (b *borrowedHistorySegmentReader) Close() error {
	if b == nil || b.entry == nil || !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	return b.cache.releaseAccessorReader(b.entry)
}

func makeImmutableAccessorKey(ref SegmentRef) immutableAccessorKey {
	return immutableAccessorKey{
		path:      ref.Path,
		size:      ref.Size,
		checksum:  ref.Checksum,
		rows:      ref.Rows,
		fromTxNum: ref.FromTxNum,
		toTxNum:   ref.ToTxNum,
	}
}

func accessorReaderCharge(r historySegmentReader) int {
	if _, ok := r.(*compressedBlockReader); ok {
		return immutableAccessorCompressedChargeBytes
	}
	return immutableAccessorUncompressedChargeBytes
}

func detachHistorySegmentReaderContext(r historySegmentReader) {
	switch v := r.(type) {
	case *historyAccessorPages:
		v.detachContext()
	case *compressedBlockReader:
		if pages, ok := v.f.(*historyAccessorPages); ok {
			pages.detachContext()
		}
	case *historyReferenceReader:
		v.detachContext()
	}
}

func segmentReaderCharge(r historySegmentReader) int {
	switch r.(type) {
	case *compressedBlockReader, *historyReferenceReader:
		return immutableSegmentCompressedChargeBytes
	default:
		return immutableSegmentUncompressedChargeBytes
	}
}

// acquireHistorySegmentReader returns a request-scoped *stateDomainChangeHistoryReader
// backed by a ref-counted, FD- and byte-bounded shared .seg reader so repeated
// cold-history lookups avoid openat/close syscalls and reuse decoded Zstd blocks.
func (c *ImmutableReadCache) acquireHistorySegmentReader(ctx context.Context, dir string, ref SegmentRef) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	if err := contextError(ctx); err != nil {
		return nil, 0, stateDomainChangeBinaryHeader{}, err
	}
	if c == nil || c.cfg.SegmentMaxReaders <= 0 || c.cfg.SegmentMaxBytes <= 0 {
		return openHistorySegmentForReadContext(ctx, dir, ref, cbCacheBlocks, false)
	}
	wrap := func(entry *cachedAccessorReader) *stateDomainChangeHistoryReader {
		borrowed := &borrowedHistorySegmentReader{ctx: ctx, cache: c, entry: entry}
		return &stateDomainChangeHistoryReader{
			historySegmentReader: borrowed,
			ctx:                  ctx,
			header:               entry.header,
			logicalSize:          entry.logicalSize,
			ref:                  ref,
			dir:                  dir,
		}
	}

	key := makeImmutableAccessorKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := c.segEntries[key]; ok {
			entry := elem.Value.(*cachedAccessorReader)
			if !entry.retired {
				entry.refs++
				c.segLRU.MoveToFront(elem)
				header, logicalSize := entry.header, entry.logicalSize
				c.mu.Unlock()
				c.statsSegHits.Add(1)
				immutableCacheSegmentHits.Inc(1)
				return wrap(entry), logicalSize, header, nil
			}
		}
	}
	c.mu.Unlock()

	c.statsSegMisses.Add(1)
	immutableCacheSegmentMisses.Inc(1)
	opened, logicalSize, header, err := openHistorySegmentForReadContext(ctx, dir, ref, immutableSegmentCacheBlocks, false)
	if err != nil {
		return nil, 0, stateDomainChangeBinaryHeader{}, err
	}
	hist, ok := opened.(*stateDomainChangeHistoryReader)
	if !ok || hist.historySegmentReader == nil {
		return opened, logicalSize, header, nil
	}
	underlying := hist.historySegmentReader
	if c.decodedBlocks != nil {
		if cb, ok := underlying.(*compressedBlockReader); ok {
			cb.attachSharedBlockCache(c.decodedBlocks)
		}
	}
	charge := segmentReaderCharge(underlying)
	if c.decodedBlocks != nil {
		if _, ok := underlying.(*compressedBlockReader); ok {
			// Decoded blocks are accounted in c.decodedBlocks; charge only
			// descriptor + block-table metadata so all 256 FDs stay warm.
			charge = 128 << 10
		}
	}
	if charge > c.cfg.SegmentMaxBytes {
		return opened, logicalSize, header, nil
	}
	detachHistorySegmentReaderContext(underlying)

	var closers []func() error
	c.mu.Lock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		c.mu.Unlock()
		return opened, logicalSize, header, nil
	}
	if elem, ok := c.segEntries[key]; ok {
		existing := elem.Value.(*cachedAccessorReader)
		if !existing.retired {
			existing.refs++
			c.segLRU.MoveToFront(elem)
			h, sz := existing.header, existing.logicalSize
			c.mu.Unlock()
			_ = underlying.Close()
			return wrap(existing), sz, h, nil
		}
	}
	for (c.segLRU.Len() >= c.cfg.SegmentMaxReaders || c.segBytes+charge > c.cfg.SegmentMaxBytes) && c.segLRU.Len() > 0 {
		if fn := c.removeSegElemLocked(c.segLRU.Back()); fn != nil {
			closers = append(closers, fn)
		}
		c.recordEvictionLocked()
	}
	entry := &cachedAccessorReader{
		key:         key,
		reader:      underlying,
		header:      header,
		logicalSize: logicalSize,
		charge:      charge,
		refs:        1,
	}
	elem := c.segLRU.PushFront(entry)
	c.segEntries[key] = elem
	c.segBytes += charge
	set := c.segByPath[key.path]
	if set == nil {
		set = make(map[immutableAccessorKey]struct{})
		c.segByPath[key.path] = set
	}
	set[key] = struct{}{}
	immutableCacheSegmentOpenFDs.Update(int64(len(c.segEntries)))
	immutableCacheSegmentBytes.Update(int64(c.segBytes))
	c.mu.Unlock()

	for _, fn := range closers {
		_ = fn()
	}
	return wrap(entry), logicalSize, header, nil
}

func (c *ImmutableReadCache) removeSegElemLocked(elem *list.Element) func() error {
	entry := elem.Value.(*cachedAccessorReader)
	c.segLRU.Remove(elem)
	delete(c.segEntries, entry.key)
	c.segBytes -= entry.charge
	if set := c.segByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.segByPath, entry.key.path)
		}
	}
	return c.retireAccessorLocked(entry)
}

func (c *ImmutableReadCache) acquireAccessorReader(ctx context.Context, dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	if err := contextError(ctx); err != nil {
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if c == nil || c.cfg.AccessorMaxReaders <= 0 || c.cfg.AccessorMaxBytes <= 0 {
		return openStateDomainChangeBinaryAccessorReaderContext(ctx, dir, ref)
	}
	key := makeImmutableAccessorKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := c.kvEntries[key]; ok {
			entry := elem.Value.(*cachedAccessorReader)
			if !entry.retired {
				entry.refs++
				c.kvLRU.MoveToFront(elem)
				header, logicalSize := entry.header, entry.logicalSize
				c.mu.Unlock()
				c.statsKVHits.Add(1)
				immutableCacheAccessorHits.Inc(1)
				return &borrowedHistorySegmentReader{ctx: ctx, cache: c, entry: entry}, header, logicalSize, nil
			}
		}
	}
	c.mu.Unlock()

	c.statsKVMisses.Add(1)
	immutableCacheAccessorMisses.Inc(1)
	reader, header, logicalSize, err := openStateDomainChangeBinaryAccessorReaderWithCacheLimitContext(ctx, dir, ref, immutableAccessorCacheBlocks)
	if err != nil {
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if c.decodedBlocks != nil {
		if cb, ok := reader.(*compressedBlockReader); ok {
			cb.attachSharedBlockCache(c.decodedBlocks)
		}
	}
	charge := accessorReaderCharge(reader)
	if charge > c.cfg.AccessorMaxBytes {
		return reader, header, logicalSize, nil
	}
	// Detach the opening request's context so cancellation of request A cannot
	// poison subsequent callers; each borrower enforces its own ctx in ReadAt.
	detachHistorySegmentReaderContext(reader)

	var closers []func() error
	c.mu.Lock()
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		c.mu.Unlock()
		return reader, header, logicalSize, nil
	}
	if elem, ok := c.kvEntries[key]; ok {
		existing := elem.Value.(*cachedAccessorReader)
		if !existing.retired {
			existing.refs++
			c.kvLRU.MoveToFront(elem)
			h, sz := existing.header, existing.logicalSize
			c.mu.Unlock()
			_ = reader.Close()
			return &borrowedHistorySegmentReader{ctx: ctx, cache: c, entry: existing}, h, sz, nil
		}
	}
	for (c.kvLRU.Len() >= c.cfg.AccessorMaxReaders || c.kvBytes+charge > c.cfg.AccessorMaxBytes) && c.kvLRU.Len() > 0 {
		if fn := c.removeKVElemLocked(c.kvLRU.Back()); fn != nil {
			closers = append(closers, fn)
		}
		c.recordEvictionLocked()
	}
	entry := &cachedAccessorReader{
		key:         key,
		reader:      reader,
		header:      header,
		logicalSize: logicalSize,
		charge:      charge,
		refs:        1,
	}
	elem := c.kvLRU.PushFront(entry)
	c.kvEntries[key] = elem
	c.kvBytes += charge
	set := c.kvByPath[key.path]
	if set == nil {
		set = make(map[immutableAccessorKey]struct{})
		c.kvByPath[key.path] = set
	}
	set[key] = struct{}{}
	immutableCacheAccessorOpenFDs.Update(int64(len(c.kvEntries)))
	immutableCacheAccessorBytes.Update(int64(c.kvBytes))
	c.mu.Unlock()

	for _, fn := range closers {
		_ = fn()
	}
	return &borrowedHistorySegmentReader{ctx: ctx, cache: c, entry: entry}, header, logicalSize, nil
}

func (c *ImmutableReadCache) releaseAccessorReader(entry *cachedAccessorReader) error {
	var closeFn func() error
	c.mu.Lock()
	entry.refs--
	if entry.refs <= 0 && entry.retired && !entry.closed {
		entry.closed = true
		if entry.reader != nil {
			closeFn = entry.reader.Close
		}
	}
	c.mu.Unlock()
	if closeFn != nil {
		return closeFn()
	}
	return nil
}

func (c *ImmutableReadCache) retireAccessorLocked(entry *cachedAccessorReader) func() error {
	entry.retired = true
	if entry.refs == 0 && !entry.closed {
		entry.closed = true
		if entry.reader != nil {
			return entry.reader.Close
		}
	}
	return nil
}

func (c *ImmutableReadCache) removeKVElemLocked(elem *list.Element) func() error {
	entry := elem.Value.(*cachedAccessorReader)
	c.kvLRU.Remove(elem)
	delete(c.kvEntries, entry.key)
	c.kvBytes -= entry.charge
	if set := c.kvByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.kvByPath, entry.key.path)
		}
	}
	return c.retireAccessorLocked(entry)
}

type cachedEventLogSegment struct {
	key     immutableAccessorKey
	seg     *EventLogSegment
	charge  int
	refs    int
	retired bool
	closed  bool
}

func (c *ImmutableReadCache) syncEvLogEntryChargeLocked(entry *cachedEventLogSegment) {
	if entry == nil || entry.closed || entry.seg == nil {
		return
	}
	nowCharge := entry.seg.CachedBytes()
	delta := nowCharge - entry.charge
	if delta == 0 {
		return
	}
	entry.charge = nowCharge
	if !entry.retired {
		c.evLogBytes += delta
	} else if _, exists := c.evLogRetired[entry]; exists {
		c.evLogRetiredBytes += delta
	}
}

func (c *ImmutableReadCache) refreshEvLogChargesLocked() {
	for _, elem := range c.evLogEntries {
		c.syncEvLogEntryChargeLocked(elem.Value.(*cachedEventLogSegment))
	}
	for entry := range c.evLogRetired {
		c.syncEvLogEntryChargeLocked(entry)
	}
}

// acquireEventLogSegment returns a ref-counted open *EventLogSegment backed by
// the immutable read cache so repeated cold eth_getLogs queries reuse parsed
// headers, lookup directories, and V4/V5/V6 topic/frame caches without
// reopening the file descriptor on every call.
func (c *ImmutableReadCache) acquireEventLogSegment(dir string, ref SegmentRef) (*EventLogSegment, func() error, error) {
	if c == nil || c.cfg.EventLogMaxReaders <= 0 || c.cfg.EventLogMaxBytes <= 0 {
		seg, err := OpenEventLogSegment(dir, ref)
		if err != nil {
			return nil, nil, err
		}
		return seg, seg.Close, nil
	}
	key := makeImmutableAccessorKey(ref)
	c.mu.Lock()
	openEpoch := c.evictEpoch
	if !c.closed && c.retiringPaths[key.path] == 0 {
		if elem, ok := c.evLogEntries[key]; ok {
			entry := elem.Value.(*cachedEventLogSegment)
			if !entry.retired {
				c.syncEvLogEntryChargeLocked(entry)
				entry.refs++
				c.evLogLRU.MoveToFront(elem)
				seg := entry.seg
				c.updateGaugesLocked()
				c.mu.Unlock()
				c.statsEvLogHits.Add(1)
				immutableCacheEventLogHits.Inc(1)
				var once sync.Once
				return seg, func() error {
					var relErr error
					once.Do(func() { relErr = c.releaseEventLogSegment(entry) })
					return relErr
				}, nil
			}
		}
	}
	c.mu.Unlock()

	c.statsEvLogMisses.Add(1)
	immutableCacheEventLogMisses.Inc(1)
	openFn := c.openEventLogFn
	if openFn == nil {
		openFn = OpenEventLogSegment
	}
	seg, err := openFn(dir, ref)
	if err != nil {
		return nil, nil, err
	}
	charge := seg.CachedBytes()
	if charge > c.cfg.EventLogMaxBytes {
		return seg, seg.Close, nil
	}

	var closers []func() error
	c.mu.Lock()
	// If the cache closed, EvictPath/PruneToManifest ran while OpenEventLogSegment
	// was opening outside c.mu, or relPath is currently retiring for os.Remove,
	// skip caching so an already-unlinked FD is never pinned inside evLogLRU.
	if c.closed || c.evictEpoch != openEpoch || c.retiringPaths[key.path] > 0 {
		c.mu.Unlock()
		return seg, seg.Close, nil
	}
	if elem, ok := c.evLogEntries[key]; ok {
		existing := elem.Value.(*cachedEventLogSegment)
		if !existing.retired {
			c.syncEvLogEntryChargeLocked(existing)
			existing.refs++
			c.evLogLRU.MoveToFront(elem)
			existingSeg := existing.seg
			c.updateGaugesLocked()
			c.mu.Unlock()
			_ = seg.Close()
			var once sync.Once
			return existingSeg, func() error {
				var relErr error
				once.Do(func() { relErr = c.releaseEventLogSegment(existing) })
				return relErr
			}, nil
		}
	}
	c.refreshEvLogChargesLocked()
	for (c.evLogLRU.Len() >= c.cfg.EventLogMaxReaders || c.evLogBytes+charge > c.cfg.EventLogMaxBytes) && c.evLogLRU.Len() > 0 {
		if fn := c.removeEvLogElemLocked(c.evLogLRU.Back()); fn != nil {
			closers = append(closers, fn)
		}
		c.recordEvictionLocked()
	}
	entry := &cachedEventLogSegment{
		key:    key,
		seg:    seg,
		charge: charge,
		refs:   1,
	}
	elem := c.evLogLRU.PushFront(entry)
	c.evLogEntries[key] = elem
	c.evLogBytes += charge
	set := c.evLogByPath[key.path]
	if set == nil {
		set = make(map[immutableAccessorKey]struct{})
		c.evLogByPath[key.path] = set
	}
	set[key] = struct{}{}
	c.updateGaugesLocked()
	c.mu.Unlock()

	for _, fn := range closers {
		_ = fn()
	}
	var once sync.Once
	return seg, func() error {
		var relErr error
		once.Do(func() { relErr = c.releaseEventLogSegment(entry) })
		return relErr
	}, nil
}

func (c *ImmutableReadCache) releaseEventLogSegment(entry *cachedEventLogSegment) error {
	var (
		closeFn func() error
		closers []func() error
	)
	c.mu.Lock()
	c.syncEvLogEntryChargeLocked(entry)
	entry.refs--
	if entry.refs <= 0 && entry.retired && !entry.closed {
		if _, exists := c.evLogRetired[entry]; exists {
			delete(c.evLogRetired, entry)
			c.evLogRetiredBytes -= entry.charge
		}
		entry.closed = true
		if entry.seg != nil {
			closeFn = entry.seg.Close
		}
	} else if !entry.retired && !c.closed && c.cfg.EventLogMaxBytes > 0 {
		c.refreshEvLogChargesLocked()
		for c.evLogBytes > c.cfg.EventLogMaxBytes && c.evLogLRU.Len() > 0 {
			if fn := c.removeEvLogElemLocked(c.evLogLRU.Back()); fn != nil {
				closers = append(closers, fn)
			}
			c.recordEvictionLocked()
		}
	}
	c.updateGaugesLocked()
	c.mu.Unlock()
	var firstErr error
	if closeFn != nil {
		firstErr = closeFn()
	}
	for _, fn := range closers {
		if err := fn(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *ImmutableReadCache) retireEventLogLocked(entry *cachedEventLogSegment) func() error {
	entry.retired = true
	if entry.refs == 0 && !entry.closed {
		if _, exists := c.evLogRetired[entry]; exists {
			delete(c.evLogRetired, entry)
			c.evLogRetiredBytes -= entry.charge
		}
		entry.closed = true
		if entry.seg != nil {
			return entry.seg.Close
		}
	} else if entry.refs > 0 && !entry.closed {
		if _, exists := c.evLogRetired[entry]; !exists {
			c.evLogRetired[entry] = struct{}{}
			c.evLogRetiredBytes += entry.charge
		}
	}
	return nil
}

func (c *ImmutableReadCache) removeEvLogElemLocked(elem *list.Element) func() error {
	entry := elem.Value.(*cachedEventLogSegment)
	c.syncEvLogEntryChargeLocked(entry)
	c.evLogLRU.Remove(elem)
	delete(c.evLogEntries, entry.key)
	c.evLogBytes -= entry.charge
	if set := c.evLogByPath[entry.key.path]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.evLogByPath, entry.key.path)
		}
	}
	return c.retireEventLogLocked(entry)
}
