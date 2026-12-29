package main

import (
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// TestColdAudit20261229_MultiVolumeDiskProbeNoHysteresisWedge verifies [P1-10b]:
// when chaindata/ and state-snapshots/ reside on distinct volumes of different
// capacities (e.g. a 50 GiB OS/meta SSD with 4 GiB free = 8% healthy vs a 4 TiB
// data NVMe dropping below 2% = 80 GiB and recovering to > 4% = 160 GiB),
// cachedDiskAvailProbe surfaces the constrained 4 TiB volume while it is below
// its high/low watermarks and cleanly unlatches once the 4 TiB volume recovers.
func TestColdAudit20261229_MultiVolumeDiskProbeNoHysteresisWedge(t *testing.T) {
	const (
		giB = uint64(1 << 30)
		tiB = uint64(1 << 40)
	)
	now := time.Unix(1_700_000_000, 0)
	usages := map[string]vfs.DiskUsage{
		"/vol-small": {AvailBytes: 4 * giB, TotalBytes: 50 * giB},   // 8% free (>= 4 GiB low watermark -> healthy!)
		"/vol-large": {AvailBytes: 60 * giB, TotalBytes: 4 * tiB},   // ~1.46% free (< 2% of 4 TiB = 81.92 GiB -> breached!)
	}
	probe := &cachedDiskAvailProbe{
		paths: []string{"/vol-small", "/vol-large"},
		ttl:   time.Second,
		now:   func() time.Time { return now },
		diskFn: func(p string) (vfs.DiskUsage, error) {
			return usages[p], nil
		},
	}

	bp, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled: true,
		Now:     func() time.Time { return now },
		Probes: maintenance.BackpressureProbes{
			DiskAvailBytes: probe.sample,
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	// 1. Large volume at 60 GiB / 4 TiB (< 2%) MUST latch BackpressureDiskSpace
	// even though /vol-small has smaller raw AvailBytes (4 GiB)!
	snap1 := bp.Evaluate()
	if !snap1.Holding || snap1.Reasons&maintenance.BackpressureDiskSpace == 0 {
		t.Fatalf("expected BackpressureDiskSpace latched on 60GiB/4TiB volume, got %+v", snap1)
	}

	// 2. Large volume recovers halfway to 100 GiB / 4 TiB (in [2%, 4%) hysteresis band) -> stays latched!
	now = now.Add(2 * time.Second)
	usages["/vol-large"] = vfs.DiskUsage{AvailBytes: 100 * giB, TotalBytes: 4 * tiB}
	snap2 := bp.Evaluate()
	if !snap2.Holding || snap2.Reasons&maintenance.BackpressureDiskSpace == 0 {
		t.Fatalf("expected BackpressureDiskSpace held in hysteresis band [2%%,4%%), got %+v", snap2)
	}

	// 3. Large volume recovers to 200 GiB / 4 TiB (> 4% = 163.84 GiB) -> MUST cleanly unlatch!
	now = now.Add(2 * time.Second)
	usages["/vol-large"] = vfs.DiskUsage{AvailBytes: 200 * giB, TotalBytes: 4 * tiB}
	snap3 := bp.Evaluate()
	if snap3.Holding || snap3.Reasons != maintenance.BackpressureNone {
		t.Fatalf("expected BackpressureDiskSpace unlatched once all volumes >= low watermark, got %+v", snap3)
	}
}

// TestColdAudit20261229_CurrentDurableSolidifiedClampsUnsolidifiedFlushAndRewinds
// verifies [DeepSeek-P1-2]: currentDurableSolidifiedBlock clamps to
// min(consensusSolidified, durableFlushedHeadInDB) so a full Buffer.Flush() of
// unsolidified blocks never inflates history-expiry cutoffs and rewinds lower
// the cutoff immediately.
func TestColdAudit20261229_CurrentDurableSolidifiedClampsUnsolidifiedFlushAndRewinds(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	// Durable head flushed up to unsolidified block 100 while consensus solidified is 80 -> must clamp to 80!
	if err := rawdb.WriteStateExecutionProperties(db, rawdb.StateExecutionProperties{
		BlockNum:           100,
		Timestamp:          300_000,
		SolidifiedBlockNum: 80,
		BlockHash:          tcommon.Hash{0x64},
	}); err != nil {
		t.Fatalf("WriteStateExecutionProperties(100, solid=80): %v", err)
	}
	if got := currentDurableSolidifiedBlock(db, nil); got != 80 {
		t.Fatalf("currentDurableSolidifiedBlock(head=100, solid=80) = %d, want 80", got)
	}

	// Rewind durable head to 40 (solid=30) -> cutoff must drop immediately to 30!
	if err := rawdb.WriteStateExecutionProperties(db, rawdb.StateExecutionProperties{
		BlockNum:           40,
		Timestamp:          120_000,
		SolidifiedBlockNum: 30,
		BlockHash:          tcommon.Hash{0x28},
	}); err != nil {
		t.Fatalf("WriteStateExecutionProperties(40, solid=30): %v", err)
	}
	if got := currentDurableSolidifiedBlock(db, nil); got != 30 {
		t.Fatalf("currentDurableSolidifiedBlock(head=40, solid=30) after rewind = %d, want 30", got)
	}
}
