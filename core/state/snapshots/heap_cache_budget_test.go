package snapshots

import (
	"math"
	"testing"
)

func TestSnapshotHeapCacheBudgetScaling(t *testing.T) {
	def := DefaultSnapshotHeapCacheBudget()
	// Unconstrained and >= 8 GiB hosts retain exact full production defaults.
	for _, limit := range []int64{0, -1, math.MaxInt64, 8 << 30, 20 << 30} {
		got := SnapshotHeapCacheBudgetForHeapLimit(limit)
		if got.ManifestCacheBytes != def.ManifestCacheBytes ||
			got.StorageRoutingMetadataBytes != def.StorageRoutingMetadataBytes ||
			got.AccountRoutingMetadataBytes != def.AccountRoutingMetadataBytes ||
			got.SystemRoutingBytes != def.SystemRoutingBytes ||
			got.HistoryTxDirectoryBytes != def.HistoryTxDirectoryBytes ||
			got.HistoryTxRunBytes != def.HistoryTxRunBytes ||
			got.ColdRangeCacheBytes != def.ColdRangeCacheBytes {
			t.Fatalf("limit=%d scaled unexpectedly: got %+v want %+v", limit, got, def)
		}
	}

	// 2 GiB constrained node must proportionally shrink every sub-cache below defaults.
	small := SnapshotHeapCacheBudgetForHeapLimit(2 << 30)
	if small.TotalBudgetBytes >= def.TotalBudgetBytes/2 {
		t.Fatalf("2 GiB total budget %d did not shrink substantially below full %d", small.TotalBudgetBytes, def.TotalBudgetBytes)
	}
	if small.ManifestCacheBytes != 64<<20 {
		t.Fatalf("2 GiB ManifestCacheBytes = %d, want 64 MiB", small.ManifestCacheBytes)
	}
	if small.StorageRoutingMetadataBytes != 32<<20 {
		t.Fatalf("2 GiB StorageRoutingMetadataBytes = %d, want 32 MiB", small.StorageRoutingMetadataBytes)
	}
	if small.HistoryTxDirectoryBytes != 16<<20 || small.HistoryTxRunBytes != 8<<20 {
		t.Fatalf("2 GiB tx metadata budgets = (%d, %d), want (16 MiB, 8 MiB)", small.HistoryTxDirectoryBytes, small.HistoryTxRunBytes)
	}
	if small.ColdRangeCacheBytes != 8<<20 {
		t.Fatalf("2 GiB ColdRangeCacheBytes = %d, want 8 MiB", small.ColdRangeCacheBytes)
	}

	// Tiny 256 MiB heap clamps safely at operational floors (never zero/negative).
	tiny := SnapshotHeapCacheBudgetForHeapLimit(256 << 20)
	if tiny.ManifestCacheBytes != 16<<20 || tiny.StorageRoutingMetadataBytes != 16<<20 ||
		tiny.AccountRoutingMetadataBytes != 8<<20 || tiny.ColdRangeCacheBytes != 4<<20 {
		t.Fatalf("256 MiB floor budgets unexpected: %+v", tiny)
	}
}

func TestApplySnapshotHeapCacheBudgetTrimsResidentCaches(t *testing.T) {
	t.Cleanup(func() {
		ApplySnapshotHeapCacheBudgetForHeapLimit(0)
	})

	// Seed sharedStorageRoutingMetadata with 3 entries totaling 30 MiB.
	ApplySnapshotHeapCacheBudgetForHeapLimit(0)
	for i := byte(1); i <= 3; i++ {
		var d [32]byte
		d[0] = i
		putSharedStorageRoutingMetadata(d, &storageRoutingMetadata{}, 10<<20)
	}
	if occ := CurrentSnapshotHeapCacheOccupancy(); occ.StorageRoutingBytes < 30<<20 {
		t.Fatalf("expected >= 30 MiB storage routing resident, got %d", occ.StorageRoutingBytes)
	}

	// Seed sharedHistoryTxDirectories and test ring compaction on resize.
	for i := uint64(1); i <= 6; i++ {
		k := historyTxDirectoryKey{records: i}
		raw := make([]byte, 1024)
		raw[0] = byte(i)
		sharedHistoryTxDirectories.put(k, raw, make([]historyTxPage, 16))
	}

	// Apply a 1 GiB budget: storage routing cap drops to 16 MiB, so at least
	// two 10 MiB entries must be evicted immediately.
	ApplySnapshotHeapCacheBudgetForHeapLimit(1 << 30)
	occ := CurrentSnapshotHeapCacheOccupancy()
	if occ.StorageRoutingBytes > 16<<20 {
		t.Fatalf("after 1 GiB shrink, storage routing resident = %d, want <= 16 MiB", occ.StorageRoutingBytes)
	}

	// Verify activeManifestCacheDefaultBytes reflects 1 GiB budget (32 MiB)
	// unless overridden by explicit env var.
	gotBudget, err := manifestCacheConfiguredBudget()
	if err != nil {
		t.Fatalf("manifestCacheConfiguredBudget: %v", err)
	}
	if gotBudget != 32<<20 {
		t.Fatalf("manifest cache default budget under 1 GiB = %d, want 32 MiB", gotBudget)
	}
	t.Setenv(manifestCacheBudgetEnv, "12345678")
	gotOverride, err := manifestCacheConfiguredBudget()
	if err != nil || gotOverride != 12345678 {
		t.Fatalf("explicit env override = (%d, %v), want (12345678, nil)", gotOverride, err)
	}

	// Verify metadataRoutingPageCache.setLimit trims oldest entries safely.
	mc := &metadataRoutingPageCache{limit: 5}
	for i := uint64(1); i <= 5; i++ {
		mc.put(metadataRoutingCacheKey{rows: i}, map[[32]byte]metadataSourceFilter{})
	}
	mc.setLimit(2)
	if _, ok := mc.get(metadataRoutingCacheKey{rows: 1}); ok {
		t.Fatalf("expected oldest metadata page 1 evicted after setLimit(2)")
	}
	if _, ok := mc.get(metadataRoutingCacheKey{rows: 5}); !ok {
		t.Fatalf("expected newest metadata page 5 retained after setLimit(2)")
	}
}
