package snapshots

import (
	"math"
	"runtime/debug"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/metrics"
)

const (
	// snapshotHeapCacheFullBudgetThreshold is the GOMEMLIMIT floor at or above
	// which all snapshot Go heap caches keep their full production defaults.
	snapshotHeapCacheFullBudgetThreshold = int64(8 << 30) // 8 GiB

	// Nominal per-page estimate used only to account for the metadata routing
	// page cache inside SnapshotHeapCacheBudget.TotalBudgetBytes.
	metadataRoutingNominalPageBytes = 1 << 20
)

var (
	heapCacheMemLimitGauge           = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/gomemlimit_bytes", nil)
	heapCacheTotalBudgetGauge        = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/total_budget_bytes", nil)
	heapCacheStorageRoutingGauge     = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_storage_routing_bytes", nil)
	heapCacheAuxKVRoutingGauge       = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_aux_kv_routing_bytes", nil)
	heapCacheAccountRoutingGauge     = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_account_routing_bytes", nil)
	heapCacheTxDirectoryGauge        = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_tx_directory_bytes", nil)
	heapCacheTxRunGauge              = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_tx_run_bytes", nil)
	heapCacheTxScratchGauge          = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_tx_scratch_bytes", nil)
	heapCacheColdRangeBudgetGauge    = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/cold_range_budget_bytes", nil)
	heapCacheEventLogBudgetGauge     = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/event_log_budget_bytes", nil)
	heapCacheManifestDefaultGauge    = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/manifest_default_budget_bytes", nil)
	heapCacheSharedRoutingBudget     = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_routing_budget_bytes", nil)
	heapCacheSharedTxMetadataBudget  = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"heap_cache/shared_tx_metadata_budget_bytes", nil)
	activeSnapshotHeapCacheBudgetPtr atomic.Pointer[SnapshotHeapCacheBudget]
)

// SnapshotHeapCacheBudget holds a coordinated set of Go heap cache limits for
// cold-history snapshot readers and package-level shared caches derived from
// one runtime GOMEMLIMIT ceiling.
type SnapshotHeapCacheBudget struct {
	HeapLimitBytes                int64
	TotalBudgetBytes              int64
	ImmutableReadCache            ImmutableReadCacheConfig
	ManifestCacheBytes            uint64
	StorageRoutingMetadataBytes   int
	StorageRoutingMetadataEntries int
	AuxKVRoutingMetadataBytes     int
	AuxKVRoutingMetadataEntries   int
	AccountRoutingMetadataBytes   int
	AccountRoutingMetadataEntries int
	SystemRoutingBytes            int
	MetadataRoutingPages          int
	HistoryTxDirectoryBytes       int
	HistoryTxDirectoryEntries     int
	HistoryTxRunBytes             int
	HistoryTxRunEntries           int
	HistoryTxScratchBytes         int
	HistoryTxScratchCount         int
	ColdRangeCacheBytes           int
	ColdRangeCacheEntries         int
}

// DefaultSnapshotHeapCacheBudget returns the full production budgets used on
// unconstrained hosts and hosts with GOMEMLIMIT >= 8 GiB.
func DefaultSnapshotHeapCacheBudget() SnapshotHeapCacheBudget {
	b := SnapshotHeapCacheBudget{
		HeapLimitBytes:                0,
		ImmutableReadCache:            DefaultImmutableReadCacheConfig(),
		ManifestCacheBytes:            manifestCacheDefaultBytes,
		StorageRoutingMetadataBytes:   storageRoutingSharedMetadataMaxBytes,
		StorageRoutingMetadataEntries: storageRoutingSharedMetadataEntries,
		AuxKVRoutingMetadataBytes:     auxKVRoutingSharedMetadataMaxBytes,
		AuxKVRoutingMetadataEntries:   auxKVRoutingSharedMetadataEntries,
		AccountRoutingMetadataBytes:   systemHistoryRoutingMaxBytes,
		AccountRoutingMetadataEntries: accountRoutingSharedMetadataEntries,
		SystemRoutingBytes:            systemHistoryRoutingMaxBytes,
		MetadataRoutingPages:          metadataRoutingSharedCachePages,
		HistoryTxDirectoryBytes:       historyTxDirectoryCacheBytes,
		HistoryTxDirectoryEntries:     4096,
		HistoryTxRunBytes:             historyTxRunCacheBytes,
		HistoryTxRunEntries:           8192,
		HistoryTxScratchBytes:         historyTxScratchBytes,
		HistoryTxScratchCount:         historyTxScratchCount,
		ColdRangeCacheBytes:           historyColdRangeCacheBytes,
		ColdRangeCacheEntries:         historyColdRangeCacheEntries,
	}
	b.TotalBudgetBytes = b.computeTotalBytes()
	return b
}

func (b SnapshotHeapCacheBudget) computeTotalBytes() int64 {
	return int64(b.ImmutableReadCache.TotalBudgetBytes()) +
		int64(b.ManifestCacheBytes) +
		int64(b.StorageRoutingMetadataBytes) +
		int64(b.AuxKVRoutingMetadataBytes) +
		int64(b.AccountRoutingMetadataBytes) +
		int64(b.SystemRoutingBytes)*2 + // broad + small system routing
		int64(b.MetadataRoutingPages)*metadataRoutingNominalPageBytes +
		int64(b.HistoryTxDirectoryBytes) +
		int64(b.HistoryTxRunBytes) +
		int64(b.HistoryTxScratchBytes) +
		int64(b.ColdRangeCacheBytes)
}

// SnapshotHeapCacheBudgetForHeapLimit derives coordinated cache budgets from
// heapLimitBytes (typically debug.SetMemoryLimit(-1)). Unconstrained hosts and
// hosts with GOMEMLIMIT >= 8 GiB retain full production defaults unchanged.
// Smaller heaps scale all sub-caches proportionally down to operational floors
// so package-level caches cannot silently consume a large share of GOMEMLIMIT.
func SnapshotHeapCacheBudgetForHeapLimit(heapLimitBytes int64) SnapshotHeapCacheBudget {
	def := DefaultSnapshotHeapCacheBudget()
	if heapLimitBytes <= 0 || heapLimitBytes == math.MaxInt64 {
		return def
	}
	def.HeapLimitBytes = heapLimitBytes
	if heapLimitBytes >= snapshotHeapCacheFullBudgetThreshold {
		def.ImmutableReadCache = ImmutableReadCacheConfigForHeapLimit(heapLimitBytes)
		def.TotalBudgetBytes = def.computeTotalBytes()
		return def
	}
	scaleInt := func(full, floor int) int {
		scaled := int(int64(full) * heapLimitBytes / snapshotHeapCacheFullBudgetThreshold)
		if scaled < floor {
			return floor
		}
		if scaled > full {
			return full
		}
		return scaled
	}
	scaleUint64 := func(full, floor uint64) uint64 {
		scaled := uint64(float64(full) * float64(heapLimitBytes) / float64(snapshotHeapCacheFullBudgetThreshold))
		if scaled < floor {
			return floor
		}
		if scaled > full {
			return full
		}
		return scaled
	}
	b := SnapshotHeapCacheBudget{
		HeapLimitBytes:                heapLimitBytes,
		ImmutableReadCache:            ImmutableReadCacheConfigForHeapLimit(heapLimitBytes),
		ManifestCacheBytes:            scaleUint64(def.ManifestCacheBytes, 16<<20),
		StorageRoutingMetadataBytes:   scaleInt(def.StorageRoutingMetadataBytes, 16<<20),
		StorageRoutingMetadataEntries: scaleInt(def.StorageRoutingMetadataEntries, 64),
		AuxKVRoutingMetadataBytes:     scaleInt(def.AuxKVRoutingMetadataBytes, 8<<20),
		AuxKVRoutingMetadataEntries:   scaleInt(def.AuxKVRoutingMetadataEntries, 32),
		AccountRoutingMetadataBytes:   scaleInt(def.AccountRoutingMetadataBytes, 8<<20),
		AccountRoutingMetadataEntries: scaleInt(def.AccountRoutingMetadataEntries, 32),
		SystemRoutingBytes:            scaleInt(def.SystemRoutingBytes, 8<<20),
		MetadataRoutingPages:          scaleInt(def.MetadataRoutingPages, 16),
		HistoryTxDirectoryBytes:       scaleInt(def.HistoryTxDirectoryBytes, 8<<20),
		HistoryTxDirectoryEntries:     scaleInt(def.HistoryTxDirectoryEntries, 512),
		HistoryTxRunBytes:             scaleInt(def.HistoryTxRunBytes, 4<<20),
		HistoryTxRunEntries:           scaleInt(def.HistoryTxRunEntries, 1024),
		HistoryTxScratchBytes:         scaleInt(def.HistoryTxScratchBytes, 2<<20),
		HistoryTxScratchCount:         scaleInt(def.HistoryTxScratchCount, 8),
		ColdRangeCacheBytes:           scaleInt(def.ColdRangeCacheBytes, 4<<20),
		ColdRangeCacheEntries:         scaleInt(def.ColdRangeCacheEntries, 4096),
	}
	b.TotalBudgetBytes = b.computeTotalBytes()
	return b
}

// ActiveSnapshotHeapCacheBudget returns the currently applied snapshot heap
// cache budget, falling back to DefaultSnapshotHeapCacheBudget when none has
// been explicitly applied.
func ActiveSnapshotHeapCacheBudget() SnapshotHeapCacheBudget {
	if p := activeSnapshotHeapCacheBudgetPtr.Load(); p != nil {
		return *p
	}
	return DefaultSnapshotHeapCacheBudget()
}

// ApplySnapshotHeapCacheBudgetForRuntime computes and applies the coordinated
// snapshot heap cache budget for the current process GOMEMLIMIT.
func ApplySnapshotHeapCacheBudgetForRuntime() SnapshotHeapCacheBudget {
	return ApplySnapshotHeapCacheBudgetForHeapLimit(debug.SetMemoryLimit(-1))
}

// ApplySnapshotHeapCacheBudgetForHeapLimit applies the derived cache budgets
// to every package-level snapshot cache, trims resident entries exceeding any
// lowered cap, and updates unified Prometheus budget/occupancy gauges.
func ApplySnapshotHeapCacheBudgetForHeapLimit(heapLimitBytes int64) SnapshotHeapCacheBudget {
	budget := SnapshotHeapCacheBudgetForHeapLimit(heapLimitBytes)
	copied := budget
	activeSnapshotHeapCacheBudgetPtr.Store(&copied)

	resizeSharedStorageRoutingMetadata(budget.StorageRoutingMetadataEntries, budget.StorageRoutingMetadataBytes)
	resizeSharedAuxKVRoutingMetadata(budget.AuxKVRoutingMetadataEntries, budget.AuxKVRoutingMetadataBytes)
	resizeSharedAccountRoutingMetadata(budget.AccountRoutingMetadataEntries, budget.AccountRoutingMetadataBytes)
	resizeSharedSystemHistoryRouting(budget.SystemRoutingBytes)
	resizeSharedSmallSystemHistoryRouting(budget.SystemRoutingBytes)
	sharedMetadataHistoryRouting.setLimit(budget.MetadataRoutingPages)
	sharedHistoryTxDirectories.resize(budget.HistoryTxDirectoryBytes, budget.HistoryTxDirectoryEntries)
	sharedHistoryTxRuns.resize(budget.HistoryTxRunBytes, budget.HistoryTxRunEntries)
	sharedHistoryTxScratch.resize(budget.HistoryTxScratchBytes, budget.HistoryTxScratchCount)

	// Recompute resident gauges and publish budget gauges.
	heapCacheMemLimitGauge.Update(budget.HeapLimitBytes)
	heapCacheTotalBudgetGauge.Update(budget.TotalBudgetBytes)
	heapCacheColdRangeBudgetGauge.Update(int64(budget.ColdRangeCacheBytes))
	heapCacheEventLogBudgetGauge.Update(int64(budget.ImmutableReadCache.EventLogMaxBytes))
	heapCacheManifestDefaultGauge.Update(manifestCacheMetricBytes(budget.ManifestCacheBytes))
	heapCacheSharedRoutingBudget.Update(int64(budget.StorageRoutingMetadataBytes) +
		int64(budget.AuxKVRoutingMetadataBytes) +
		int64(budget.AccountRoutingMetadataBytes) +
		int64(budget.SystemRoutingBytes)*2 +
		int64(budget.MetadataRoutingPages)*metadataRoutingNominalPageBytes)
	heapCacheSharedTxMetadataBudget.Update(int64(budget.HistoryTxDirectoryBytes) +
		int64(budget.HistoryTxRunBytes) +
		int64(budget.HistoryTxScratchBytes))
	return budget
}

// SnapshotHeapCacheOccupancy reports live estimated resident bytes across the
// package-level shared snapshot caches.
type SnapshotHeapCacheOccupancy struct {
	StorageRoutingBytes int
	AuxKVRoutingBytes   int
	AccountRoutingBytes int
	SystemRoutingBytes  int
	SmallSystemBytes    int
	TxDirectoryBytes    int
	TxRunBytes          int
	TxScratchBytes      int
	ManifestBytes       uint64
}

// CurrentSnapshotHeapCacheOccupancy snapshots current resident byte estimates
// across the package-level snapshot caches.
func CurrentSnapshotHeapCacheOccupancy() SnapshotHeapCacheOccupancy {
	var occ SnapshotHeapCacheOccupancy
	sharedStorageRoutingMetadata.Lock()
	occ.StorageRoutingBytes = sharedStorageRoutingMetadata.bytes
	sharedStorageRoutingMetadata.Unlock()

	sharedAuxKVRoutingMetadata.Lock()
	occ.AuxKVRoutingBytes = sharedAuxKVRoutingMetadata.bytes
	sharedAuxKVRoutingMetadata.Unlock()

	sharedAccountRoutingMetadata.Lock()
	occ.AccountRoutingBytes = sharedAccountRoutingMetadata.bytes
	sharedAccountRoutingMetadata.Unlock()

	sharedSystemHistoryRouting.Lock()
	occ.SystemRoutingBytes = sharedSystemHistoryRouting.charge
	sharedSystemHistoryRouting.Unlock()

	sharedSmallSystemHistoryRouting.Lock()
	occ.SmallSystemBytes = sharedSmallSystemHistoryRouting.charge
	sharedSmallSystemHistoryRouting.Unlock()

	sharedHistoryTxDirectories.mu.RLock()
	occ.TxDirectoryBytes = sharedHistoryTxDirectories.bytes
	sharedHistoryTxDirectories.mu.RUnlock()

	sharedHistoryTxRuns.mu.RLock()
	occ.TxRunBytes = sharedHistoryTxRuns.bytes
	sharedHistoryTxRuns.mu.RUnlock()

	sharedHistoryTxScratch.mu.Lock()
	occ.TxScratchBytes = sharedHistoryTxScratch.bytes
	sharedHistoryTxScratch.mu.Unlock()

	loadedManifestCache.mu.Lock()
	occ.ManifestBytes = loadedManifestCache.charge
	loadedManifestCache.mu.Unlock()
	return occ
}

func activeManifestCacheDefaultBytes() uint64 {
	if p := activeSnapshotHeapCacheBudgetPtr.Load(); p != nil && p.ManifestCacheBytes > 0 {
		return p.ManifestCacheBytes
	}
	return manifestCacheDefaultBytes
}

func activeColdRangeCacheLimits() (maxBytes, maxEntries int) {
	if p := activeSnapshotHeapCacheBudgetPtr.Load(); p != nil && p.ColdRangeCacheBytes > 0 && p.ColdRangeCacheEntries > 0 {
		return p.ColdRangeCacheBytes, p.ColdRangeCacheEntries
	}
	return historyColdRangeCacheBytes, historyColdRangeCacheEntries
}
