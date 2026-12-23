package pruning

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func postingWorkerTestBoundary(height uint64, proof byte) PostingPruneBoundary {
	return PostingPruneBoundary{PrunedThrough: height, ProofHead: height + 100, ProofHash: common.Hash{proof}}
}

func postingWorkerTestPressure(now time.Time) maintenance.StoragePressure {
	return maintenance.StoragePressure{Available: true, SampledAt: now,
		DeviceAvailable: true, DeviceSampledAt: now, DeviceBusyPPM: 500_000,
		DeviceAwait: time.Millisecond, DeviceQueueMilli: 1000,
		L0Sublevels: 1, L0StopWritesThreshold: 64, MemTableCount: 1, MemTableStopWritesThreshold: 8}
}

func postingWorkerTestConfig(t *testing.T, boundary func() PostingPruneBoundary, chunk PostingPruneChunkFunc) PostingPruneWorkerConfig {
	t.Helper()
	return PostingPruneWorkerConfig{Boundary: boundary, Chunk: chunk,
		LoadProbe:     func() maintenance.StoragePressure { return postingWorkerTestPressure(time.Now()) },
		HeavyWorkGate: maintenance.NewHeavyWorkGate(), MinAdvanceBlocks: 10,
		Interval: time.Millisecond, MetricsNamespace: "test/" + t.Name() + "/"}
}

func runPostingWorkerTestChunk(t *testing.T, w *PostingPruneWorker) {
	t.Helper()
	if err := w.runChunk(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPostingPruneWorkerRecordsFailedAndDeferredPhases(t *testing.T) {
	boom := errors.New("injected submit failure")
	calls := 0
	w := NewPostingPruneWorker(postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
		func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			calls++
			switch calls {
			case 1:
				return PostingPruneChunkOutcome{Timings: PostingPruneTimings{ChainWait: 20, ChainHeld: 12, Admission: 2, Proof: 3, GateHeld: 10},
					Result: rawdb.StateChangePostingPruneChunkResult{RowsScanned: 2, ScanDuration: 4, WriteDuration: 3}}, boom
			case 2:
				return PostingPruneChunkOutcome{Timings: PostingPruneTimings{ChainWait: 5, ChainHeld: 2, Admission: 1}, PressureDeferred: true}, nil
			default:
				return PostingPruneChunkOutcome{Timings: PostingPruneTimings{ChainWait: 8, ChainHeld: 3, Admission: 2}, GateDeferred: true}, nil
			}
		}))
	t.Cleanup(func() { _ = w.Stop() })
	if err := w.runChunk(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("failed callback=%v", err)
	}
	runPostingWorkerTestChunk(t, w)
	runPostingWorkerTestChunk(t, w)
	if w.counts["callbacks"] != 3 || w.counts["errors"] != 1 || w.counts["deferred/pressure"] != 1 || w.counts["deferred/gate"] != 1 || w.counts["deferred/chain"] != 0 || w.counts["chunks"] != 0 || len(w.cursor) != 0 {
		t.Fatalf("deferral accounting changed cursor or counts: %+v", w.counts)
	}
	for name, want := range map[string]int64{
		"phase/chain_wait/last_ns": 8, "phase/chain_wait/max_ns": 20, "phase/chain_wait/total_ns": 33,
		"phase/chain_held/total_ns": 17, "phase/admission/total_ns": 5,
		"phase/proof/last_ns": 0, "phase/proof/total_ns": 3,
		"phase/scan/last_ns": 0, "phase/scan/max_ns": 4, "phase/scan/total_ns": 4,
		"phase/write/last_ns": 0, "phase/write/max_ns": 3, "phase/write/total_ns": 3,
		"phase/gate_held/last_ns": 0, "phase/gate_held/total_ns": 10,
	} {
		if got := w.gauges[name].Snapshot().Value(); got != want {
			t.Errorf("%s=%d want %d", name, got, want)
		}
	}
}

func TestPostingPruneWorkerKeepsFixedTargetCursorAndFailures(t *testing.T) {
	boundary := postingWorkerTestBoundary(100, 1)
	fixed := boundary
	anchor := common.Hash{3}
	boom := errors.New("posting write failed")
	calls := 0
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, got PostingPruneBoundary, gotAnchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			calls++
			if got != fixed || limits.MaxScannedRows != 4096 || limits.MaxScannedBytes != 1<<20 || limits.MaxDeleteBytes != 256<<10 || limits.MaxDuration != 10*time.Millisecond {
				t.Errorf("target or budgets changed: %+v %+v", got, limits)
			}
			if calls == 1 {
				if len(cursor) != 0 || gotAnchor != (common.Hash{}) {
					t.Error("fresh sweep inherited cursor/anchor")
				}
				return PostingPruneChunkOutcome{Anchor: anchor, Result: rawdb.StateChangePostingPruneChunkResult{NextCursor: []byte{1}, RowsScanned: 3, BytesScanned: 30, RowsDeleted: 2, BytesDeleted: 20}}, nil
			}
			if !bytes.Equal(cursor, []byte{1}) || gotAnchor != anchor {
				t.Errorf("unconfirmed cursor/anchor advanced: %x %x", cursor, gotAnchor)
			}
			switch calls {
			case 2:
				return PostingPruneChunkOutcome{Anchor: common.Hash{9}, Result: rawdb.StateChangePostingPruneChunkResult{NextCursor: []byte{9}, Complete: true, RowsScanned: 4, BytesScanned: 40, RowsDeleted: 99, BytesDeleted: 990}}, boom
			case 3:
				return PostingPruneChunkOutcome{Deferred: true, Anchor: common.Hash{9}, Result: rawdb.StateChangePostingPruneChunkResult{NextCursor: []byte{9}, RowsScanned: 5, BytesScanned: 50, RowsDeleted: 99, BytesDeleted: 990}}, nil
			default:
				return PostingPruneChunkOutcome{Anchor: anchor, Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, NextCursor: []byte{2}, RowsScanned: 1, BytesScanned: 10, RowsDeleted: 1, BytesDeleted: 10}}, nil
			}
		})
	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })
	runPostingWorkerTestChunk(t, w)
	boundary = postingWorkerTestBoundary(200, 2)
	if err := w.runChunk(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("failure = %v", err)
	}
	if w.completed != 0 || !bytes.Equal(w.cursor, []byte{1}) || w.counts["deleted/rows"] != 2 || w.gauges["last/deleted_bytes"].Snapshot().Value() != 0 {
		t.Fatalf("failure published unconfirmed work: %+v", w)
	}
	runPostingWorkerTestChunk(t, w)
	if w.target != fixed || !bytes.Equal(w.cursor, []byte{1}) || w.counts["deferred/chain"] != 1 {
		t.Fatal("deferred chain chunk changed sweep")
	}
	runPostingWorkerTestChunk(t, w)
	if w.completed != 100 || w.target != (PostingPruneBoundary{}) || len(w.cursor) != 0 || w.anchor != (common.Hash{}) {
		t.Fatalf("completion retained sweep: %+v", w)
	}
	for name, want := range map[string]uint64{"chunks": 2, "sweeps": 1, "errors": 1, "scanned/rows": 13, "scanned/bytes": 130, "deleted/rows": 3, "deleted/bytes": 30} {
		if w.counts[name] != want || w.gauges[name].Snapshot().Value() != int64(want) {
			t.Errorf("%s count=%d gauge=%d, want %d", name, w.counts[name], w.gauges[name].Snapshot().Value(), want)
		}
	}
}

func TestPostingPruneWorkerCompletionWaitsForMinimumAdvance(t *testing.T) {
	boundary := postingWorkerTestBoundary(100, 1)
	var targets []uint64
	w := NewPostingPruneWorker(postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, got PostingPruneBoundary, anchor common.Hash, cursor []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			if len(cursor) != 0 || anchor != (common.Hash{}) {
				t.Error("new target inherited old sweep cursor")
			}
			targets = append(targets, got.PrunedThrough)
			return PostingPruneChunkOutcome{Result: rawdb.StateChangePostingPruneChunkResult{Complete: true}}, nil
		}))
	t.Cleanup(func() { _ = w.Stop() })
	runPostingWorkerTestChunk(t, w)
	for _, height := range []uint64{100, 101, 109} {
		boundary = postingWorkerTestBoundary(height, 2)
		runPostingWorkerTestChunk(t, w)
	}
	if len(targets) != 1 {
		t.Fatalf("started before minimum advance: %v", targets)
	}
	boundary = postingWorkerTestBoundary(110, 3)
	runPostingWorkerTestChunk(t, w)
	if len(targets) != 2 || targets[1] != 110 || w.completed != 110 || w.counts["sweeps"] != 2 {
		t.Fatalf("minimum advance not honored: targets=%v completed=%d", targets, w.completed)
	}
}

func TestPostingPruneWorkerInvalidOrRegressedPermissionClearsSweep(t *testing.T) {
	for _, invalid := range []string{"regression", "zero", "proof-before-H", "zero-proof-hash"} {
		t.Run(invalid, func(t *testing.T) {
			boundary := postingWorkerTestBoundary(100, 1)
			calls := 0
			w := NewPostingPruneWorker(postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
				func(_ context.Context, _ PostingPruneBoundary, anchor common.Hash, cursor []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
					calls++
					if len(cursor) != 0 || anchor != (common.Hash{}) {
						t.Error("fresh permission reused rejected cursor")
					}
					return PostingPruneChunkOutcome{Anchor: common.Hash{4}, Result: rawdb.StateChangePostingPruneChunkResult{NextCursor: []byte{1}}}, nil
				}))
			t.Cleanup(func() { _ = w.Stop() })
			runPostingWorkerTestChunk(t, w)
			switch invalid {
			case "regression":
				boundary = postingWorkerTestBoundary(90, 2)
			case "zero":
				boundary = PostingPruneBoundary{}
			case "proof-before-H":
				boundary.ProofHead = 99
			case "zero-proof-hash":
				boundary.ProofHash = common.Hash{}
			}
			runPostingWorkerTestChunk(t, w)
			if calls != 1 || w.target != (PostingPruneBoundary{}) || len(w.cursor) != 0 || w.anchor != (common.Hash{}) || w.completed != 0 || w.counts["resets"] != 1 {
				t.Fatalf("invalid permission kept/restarted sweep: calls=%d worker=%+v", calls, w)
			}
			runPostingWorkerTestChunk(t, w)
			if calls != 1 || w.counts["resets"] != 1 {
				t.Fatalf("same rejected permission retried: calls=%d resets=%d", calls, w.counts["resets"])
			}
			boundary = postingWorkerTestBoundary(101, 3)
			runPostingWorkerTestChunk(t, w)
			if calls != 2 || w.target != boundary {
				t.Fatal("new successful permission did not restart sweep")
			}
		})
	}
}

func TestPostingPruneWorkerChainProofChangeRequiresNewPermission(t *testing.T) {
	boundary := postingWorkerTestBoundary(100, 1)
	calls := 0
	w := NewPostingPruneWorker(postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, _ PostingPruneBoundary, anchor common.Hash, cursor []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			calls++
			if calls == 2 {
				return PostingPruneChunkOutcome{BoundaryChanged: true}, nil
			}
			if len(cursor) != 0 || anchor != (common.Hash{}) {
				t.Error("new permission kept old anchor/cursor")
			}
			return PostingPruneChunkOutcome{Anchor: common.Hash{4}, Result: rawdb.StateChangePostingPruneChunkResult{NextCursor: []byte{1}}}, nil
		}))
	t.Cleanup(func() { _ = w.Stop() })
	runPostingWorkerTestChunk(t, w)
	runPostingWorkerTestChunk(t, w)
	if w.target != (PostingPruneBoundary{}) || w.rejected != boundary || len(w.cursor) != 0 || w.completed != 0 {
		t.Fatal("chain proof failure retained sweep")
	}
	runPostingWorkerTestChunk(t, w)
	if calls != 2 {
		t.Fatal("same rejected chain permission was reused")
	}
	boundary = postingWorkerTestBoundary(100, 2)
	runPostingWorkerTestChunk(t, w)
	if calls != 3 || w.target != boundary {
		t.Fatal("new proof at the same height was not accepted")
	}
}

func TestPostingPruneWorkerCompletedHeightRegressionWaitsForFreshPermission(t *testing.T) {
	boundary := postingWorkerTestBoundary(100, 1)
	calls := 0
	w := NewPostingPruneWorker(postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, got PostingPruneBoundary, anchor common.Hash, cursor []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			calls++
			if got != boundary || len(cursor) != 0 || anchor != (common.Hash{}) {
				t.Error("fresh sweep did not start from the new permission")
			}
			return PostingPruneChunkOutcome{Result: rawdb.StateChangePostingPruneChunkResult{Complete: true}}, nil
		}))
	t.Cleanup(func() { _ = w.Stop() })
	runPostingWorkerTestChunk(t, w)
	boundary = postingWorkerTestBoundary(90, 2)
	runPostingWorkerTestChunk(t, w)
	if calls != 1 || w.completed != 0 || w.gauges["completed/block"].Snapshot().Value() != 0 || w.rejected != boundary {
		t.Fatal("completed height regression did not revoke previous completion")
	}
	runPostingWorkerTestChunk(t, w)
	if calls != 1 || w.counts["resets"] != 1 {
		t.Fatal("regressed permission was reused or repeatedly reset")
	}
	boundary = postingWorkerTestBoundary(90, 3)
	runPostingWorkerTestChunk(t, w)
	if calls != 2 || w.completed != 90 {
		t.Fatal("fresh lower-height permission was incorrectly gated by old completion")
	}
}

func TestPostingPruneWorkerInvalidCompletedProofRevokesAdvanceThreshold(t *testing.T) {
	for _, invalid := range []string{"proof-before-H", "zero-proof-hash"} {
		t.Run(invalid, func(t *testing.T) {
			boundary := postingWorkerTestBoundary(100, 1)
			calls := 0
			w := NewPostingPruneWorker(postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
				func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
					calls++
					return PostingPruneChunkOutcome{Result: rawdb.StateChangePostingPruneChunkResult{Complete: true}}, nil
				}))
			t.Cleanup(func() { _ = w.Stop() })
			runPostingWorkerTestChunk(t, w)
			if invalid == "proof-before-H" {
				boundary.ProofHead = 99
			} else {
				boundary.ProofHash = common.Hash{}
			}
			runPostingWorkerTestChunk(t, w)
			if calls != 1 || w.completed != 0 || w.gauges["completed/block"].Snapshot().Value() != 0 || w.rejected != boundary || w.counts["resets"] != 1 {
				t.Fatal("invalid proof retained completed-height threshold")
			}
			runPostingWorkerTestChunk(t, w)
			if calls != 1 || w.counts["resets"] != 1 {
				t.Fatal("unchanged invalid proof retried or repeatedly reset")
			}
			boundary = postingWorkerTestBoundary(100, 2)
			runPostingWorkerTestChunk(t, w)
			if calls != 2 || w.completed != 100 {
				t.Fatal("fresh same-height proof was blocked by revoked completion")
			}
		})
	}
}

func TestPostingPruneWorkerPressureAdmission(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*maintenance.StoragePressure)
		ready  bool
	}{
		{"healthy", func(*maintenance.StoragePressure) {}, true},
		{"busy-low-latency", func(p *maintenance.StoragePressure) { p.DeviceBusyPPM = 1_000_000 }, true},
		{"idle-high-latency", func(p *maintenance.StoragePressure) { p.DeviceBusyPPM = 0; p.DeviceAwait = 6 * time.Millisecond }, false},
		{"busy-high-latency", func(p *maintenance.StoragePressure) {
			p.DeviceBusyPPM = 1_000_000
			p.DeviceAwait = 6 * time.Millisecond
		}, false},
		{"unknown-engine", func(p *maintenance.StoragePressure) { p.Available = false }, false},
		{"unknown-device", func(p *maintenance.StoragePressure) { p.DeviceAvailable = false }, false},
		{"stale-engine", func(p *maintenance.StoragePressure) { p.SampledAt = p.SampledAt.Add(-16 * time.Second) }, false},
		{"stale-device", func(p *maintenance.StoragePressure) { p.DeviceSampledAt = p.DeviceSampledAt.Add(-16 * time.Second) }, false},
		{"zero-engine-time", func(p *maintenance.StoragePressure) { p.SampledAt = time.Time{} }, false},
		{"zero-device-time", func(p *maintenance.StoragePressure) { p.DeviceSampledAt = time.Time{} }, false},
		{"future-engine", func(p *maintenance.StoragePressure) { p.SampledAt = p.SampledAt.Add(2 * time.Second) }, false},
		{"future-device", func(p *maintenance.StoragePressure) { p.DeviceSampledAt = p.DeviceSampledAt.Add(2 * time.Second) }, false},
		{"write-stalled", func(p *maintenance.StoragePressure) { p.WriteStalled = true }, false},
		{"L0-limit", func(p *maintenance.StoragePressure) { p.L0Sublevels = 8 }, false},
		{"debt-limit-healthy-device", func(p *maintenance.StoragePressure) { p.CompactionDebt = 32 << 30 }, true},
		{"large-debt-healthy-device", func(p *maintenance.StoragePressure) { p.CompactionDebt = ^uint64(0) }, true},
		{"debt-relief-await-limit", func(p *maintenance.StoragePressure) {
			p.CompactionDebt = 40 << 30
			p.DeviceAwait = 2 * time.Millisecond
		}, true},
		{"debt-relief-await-over", func(p *maintenance.StoragePressure) {
			p.CompactionDebt = 40 << 30
			p.DeviceAwait = 2*time.Millisecond + 1
		}, false},
		{"debt-relief-queue-limit", func(p *maintenance.StoragePressure) { p.CompactionDebt = 40 << 30; p.DeviceQueueMilli = 16_000 }, true},
		{"debt-relief-queue-over", func(p *maintenance.StoragePressure) { p.CompactionDebt = 40 << 30; p.DeviceQueueMilli = 16_001 }, false},
		{"negative-latency", func(p *maintenance.StoragePressure) { p.DeviceAwait = -1 }, false},
		{"queue-limit", func(p *maintenance.StoragePressure) { p.DeviceQueueMilli = 32_001 }, false},
		{"memtable-near-stop", func(p *maintenance.StoragePressure) { p.MemTableCount = 7 }, false},
		{"engine-specific-L0-stop", func(p *maintenance.StoragePressure) { p.L0Sublevels = 3; p.L0StopWritesThreshold = 4 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
				func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
					calls++
					return PostingPruneChunkOutcome{}, nil
				})
			cfg.LoadProbe = func() maintenance.StoragePressure {
				p := postingWorkerTestPressure(time.Now())
				tc.change(&p)
				return p
			}
			w := NewPostingPruneWorker(cfg)
			t.Cleanup(func() { _ = w.Stop() })
			runPostingWorkerTestChunk(t, w)
			if (calls == 1) != tc.ready || (!tc.ready && w.counts["deferred/pressure"] != 1) {
				t.Fatalf("pressure admission calls=%d deferred=%d, want ready=%v", calls, w.counts["deferred/pressure"], tc.ready)
			}
		})
	}
}

func TestPostingDebtReliefMakesBoundedProgress(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	for h := uint64(1); h <= 20; h++ {
		if err := rawdb.WriteStateDomainChangePostingIndex(db, &rawdb.StateDomainChange{
			BlockNum: h, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.Address{0x41, 1},
		}); err != nil {
			t.Fatal(err)
		}
	}
	pressure := postingWorkerTestPressure(time.Now())
	pressure.CompactionDebt = 40 << 30 // never crosses below the former veto
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(10, 1) },
		func(ctx context.Context, b PostingPruneBoundary, _ common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			if limits.MaxScannedRows != 2 {
				t.Fatal("changed bounded budget")
			}
			r, err := rawdb.PruneStaleStateChangePostingChunkContext(ctx, db, b.PrunedThrough, cursor, limits)
			return PostingPruneChunkOutcome{Result: r, Anchor: common.Hash{2}, DebtRelief: true}, err
		})
	cfg.Limits = rawdb.StateChangePostingPruneLimits{MaxScannedRows: 2, MaxScannedBytes: 1 << 20, MaxDeleteBytes: 256 << 10, MaxDuration: 10 * time.Millisecond}
	cfg.LoadProbe = func() maintenance.StoragePressure {
		pressure.SampledAt = time.Now()
		pressure.DeviceSampledAt = time.Now()
		return pressure
	}
	w := NewPostingPruneWorker(cfg)
	defer w.Stop()
	for i := 0; i < 4; i++ {
		runPostingWorkerTestChunk(t, w)
	}
	cursor := bytes.Clone(w.cursor)
	pressure.DeviceAwait = 3 * time.Millisecond
	runPostingWorkerTestChunk(t, w)
	if !bytes.Equal(cursor, w.cursor) || w.counts["deferred/pressure"] != 1 || w.counts["callbacks"] != 4 {
		t.Fatal("pressure must preserve traversal")
	}
	pressure.DeviceAwait = time.Millisecond
	for i := 0; i < 20 && w.completed == 0; i++ {
		runPostingWorkerTestChunk(t, w)
	}
	if w.completed != 10 || w.counts["deleted/rows"] != 10 || w.counts["scanned/rows"] != 20 || w.counts["debt_relief/chunks"] != w.counts["chunks"] || w.counts["debt_relief/deleted_bytes"] != w.counts["deleted/bytes"] {
		t.Fatalf("no bounded relief progress: %+v", w.counts)
	}
	var frames, directories int
	if err := rawdb.ScanStateChangePostingFrames(context.Background(), db, func(row rawdb.StateChangePostingFrameCursor) error {
		frames++
		if row.FirstBlock <= 10 {
			t.Error("retained stale posting")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.ScanStateChangeKeyDirectory(context.Background(), db, func(rawdb.StateChangeDirectoryCursor) error {
		directories++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if frames != 10 || directories != 1 {
		t.Fatalf("retained index changed: frames=%d directories=%d", frames, directories)
	}
}

func TestPostingPruneMeasuredRecovery(t *testing.T) {
	for _, tc := range []struct {
		name           string
		interval, held time.Duration
		productive     bool
		want           time.Duration
	}{
		{"missing-timing", time.Second, 0, true, time.Second},
		{"negative-timing", time.Second, -1, true, time.Second},
		{"cheap-productive", time.Second, time.Millisecond, true, 250 * time.Millisecond},
		{"ten-ms-held", time.Second, 10 * time.Millisecond, true, 490 * time.Millisecond},
		{"slow-productive", time.Second, 100 * time.Millisecond, true, 4900 * time.Millisecond},
		{"cheap-no-progress", time.Second, time.Millisecond, false, time.Second},
		{"slow-failure", time.Second, time.Second, false, 49 * time.Second},
		{"custom-short-interval", time.Millisecond, time.Microsecond, true, time.Millisecond},
		{"duration-saturates", time.Second, time.Duration(math.MaxInt64), true, time.Duration(math.MaxInt64)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := postingPruneRecovery(tc.interval, tc.held, tc.productive); got != tc.want {
				t.Fatalf("recovery=%v want %v", got, tc.want)
			}
		})
	}
}

func TestPostingPruneCatchupLifecycleUsesHoldNotQueueTime(t *testing.T) {
	second := make(chan struct{})
	var calls atomic.Int32
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(10, 1) },
		func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			if calls.Add(1) == 2 {
				close(second)
			}
			return PostingPruneChunkOutcome{Anchor: common.Hash{2}, Result: rawdb.StateChangePostingPruneChunkResult{RowsScanned: 1, NextCursor: []byte{1}}, Timings: PostingPruneTimings{ChainHeld: time.Millisecond, ChainWait: 3 * time.Second}}, nil
		})
	cfg.Interval = 2 * time.Second
	w := NewPostingPruneWorker(cfg)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	select {
	case <-second:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("productive chunks retained long retry or counted queue wait as lock duty")
	}
	started := time.Now()
	if err := w.Stop(); err != nil {
		t.Fatal(err)
	}
	if time.Since(started) > 500*time.Millisecond {
		t.Fatal("stop failed to interrupt recovery")
	}
	if got := w.gauges["last/recovery_ns"].Snapshot().Value(); got != int64(250*time.Millisecond) {
		t.Fatalf("recovery metric %d", got)
	}
}

func TestPostingPruneRecoveryBacksOffAfterNoProgress(t *testing.T) {
	for _, mode := range []string{"success", "pressure", "gate", "boundary", "deferred", "error", "empty"} {
		t.Run(mode, func(t *testing.T) {
			cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(10, 1) },
				func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
					out := PostingPruneChunkOutcome{Anchor: common.Hash{2}, Result: rawdb.StateChangePostingPruneChunkResult{RowsScanned: 1}, Timings: PostingPruneTimings{ChainHeld: time.Millisecond}}
					switch mode {
					case "pressure":
						out.PressureDeferred = true
					case "gate":
						out.GateDeferred = true
					case "boundary":
						out.BoundaryChanged = true
					case "deferred":
						out.Deferred = true
					case "empty":
						out.Result.RowsScanned = 0
					case "error":
						return out, errors.New("injected")
					}
					return out, nil
				})
			cfg.Interval = time.Second
			w := NewPostingPruneWorker(cfg)
			defer w.Stop()
			err := w.runChunk(context.Background())
			if (err != nil) != (mode == "error") {
				t.Fatal(err)
			}
			want := time.Second
			if mode == "success" {
				want = 250 * time.Millisecond
			}
			if w.nextDelay != want {
				t.Fatalf("recovery=%v want %v", w.nextDelay, want)
			}
		})
	}
}

func TestPostingPruneWorkerBusyGateDoesNotCallChunk(t *testing.T) {
	gate := maintenance.NewHeavyWorkGate()
	release, ok := gate.TryAcquire()
	if !ok {
		t.Fatal("cannot hold fresh gate")
	}
	defer release()
	calls := 0
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
		func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			calls++
			if release, acquired := gate.TryAcquire(); !acquired {
				t.Error("worker retained a lease while calling the locking callback")
			} else {
				defer release() // The real core adapter acquires after its locks.
			}
			return PostingPruneChunkOutcome{}, nil
		})
	cfg.HeavyWorkGate = gate
	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })
	runPostingWorkerTestChunk(t, w)
	if calls != 0 || w.counts["deferred/gate"] != 1 {
		t.Fatal("busy gate admitted a chunk")
	}
	release()
	runPostingWorkerTestChunk(t, w)
	if calls != 1 {
		t.Fatal("released gate did not admit a chunk")
	}
	if release, acquired := gate.TryAcquire(); !acquired {
		t.Fatal("chunk leaked maintenance gate")
	} else {
		release()
	}
}

func TestPostingPruneWorkerStopCancelsAndJoinsInflight(t *testing.T) {
	entered, canceled, leave := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	gate := maintenance.NewHeavyWorkGate()
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
		func(ctx context.Context, _ PostingPruneBoundary, _ common.Hash, _ []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			if calls.Add(1) != 1 {
				return PostingPruneChunkOutcome{}, errors.New("unexpected second chunk")
			}
			release, ok := gate.TryAcquire()
			if !ok {
				return PostingPruneChunkOutcome{}, errors.New("cannot acquire callback lease")
			}
			defer release()
			close(entered)
			<-ctx.Done()
			close(canceled)
			<-leave
			return PostingPruneChunkOutcome{Result: rawdb.StateChangePostingPruneChunkResult{RowsScanned: 7}}, ctx.Err()
		})
	cfg.HeavyWorkGate = gate
	w := NewPostingPruneWorker(cfg)
	defer func() {
		select {
		case <-leave:
		default:
			close(leave)
		}
		_ = w.Stop()
	}()
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	postingWorkerTestWait(t, entered, "first chunk")
	stopped := make(chan struct{})
	go func() { _ = w.Stop(); close(stopped) }()
	postingWorkerTestWait(t, canceled, "inflight cancellation")
	select {
	case <-stopped:
		t.Fatal("Stop returned before inflight exit")
	default:
	}
	if release, acquired := cfg.HeavyWorkGate.TryAcquire(); acquired {
		release()
		t.Fatal("inflight chunk released gate before return")
	}
	close(leave)
	postingWorkerTestWait(t, stopped, "worker join")
	if calls.Load() != 1 || w.gauges["enabled"].Snapshot().Value() != 0 || w.counts["errors"] != 0 || w.counts["scanned/rows"] != 7 {
		t.Fatalf("stopped worker state: calls=%d enabled=%d errors=%d scanned=%d", calls.Load(), w.gauges["enabled"].Snapshot().Value(), w.counts["errors"], w.counts["scanned/rows"])
	}
	if err := w.Start(); err == nil {
		t.Fatal("stopped worker restarted")
	}
	if err := w.Stop(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * cfg.Interval)
	if calls.Load() != 1 {
		t.Fatal("worker called a chunk after Stop")
	}
	if release, acquired := cfg.HeavyWorkGate.TryAcquire(); !acquired {
		t.Fatal("Stop leaked maintenance gate")
	} else {
		release()
	}
}

func postingWorkerTestWait(t *testing.T, channel <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-channel:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for " + label)
	}
}

func TestPostingPruneWorkerStartValidationAndStopBeforeStart(t *testing.T) {
	for _, missing := range []string{"boundary", "chunk", "pressure", "partial-limits"} {
		t.Run(missing, func(t *testing.T) {
			cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return PostingPruneBoundary{} },
				func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
					t.Error("invalid worker called chunk")
					return PostingPruneChunkOutcome{}, nil
				})
			switch missing {
			case "boundary":
				cfg.Boundary = nil
			case "chunk":
				cfg.Chunk = nil
			case "pressure":
				cfg.LoadProbe = nil
			case "partial-limits":
				cfg.Limits.MaxScannedRows = 1
			}
			w := NewPostingPruneWorker(cfg)
			if err := w.Start(); err == nil {
				t.Fatal("unsafe configuration started")
			}
			if err := w.Stop(); err != nil {
				t.Fatal(err)
			}
			if err := w.Stop(); err != nil {
				t.Fatal(err)
			}
			if err := w.Start(); err == nil {
				t.Fatal("stopped worker started")
			}
		})
	}
}

func makeWorkerTestPostingCursor(ordinal byte, block uint64) []byte {
	const prefix = "state-change-posting-v4-"
	key := make([]byte, len(prefix)+8+32+8)
	copy(key, prefix)
	off := len(prefix)
	epoch := rawdb.StateChangePostingEpoch(block)
	for i := 7; i >= 0; i-- {
		key[off+i] = byte(epoch)
		epoch >>= 8
	}
	key[off+8] = ordinal
	b := block
	for i := 7; i >= 0; i-- {
		key[len(key)-8+i] = byte(b)
		b >>= 8
	}
	return key
}

func TestPostingPruneWorkerWrapAroundCursorHintAndDirectoryPhase(t *testing.T) {
	hint := makeWorkerTestPostingCursor(5, 1)
	savedHints := make([][]byte, 0, 4)
	var currentHint []byte = bytes.Clone(hint)

	type phaseCall struct {
		dir      bool
		maxRows  uint64
		cursor   []byte
		stopIncl []byte
	}
	var calls []phaseCall

	postingStep := 0
	dirStep := 0
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
		func(_ context.Context, _ PostingPruneBoundary, _ common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			calls = append(calls, phaseCall{dir: false, maxRows: limits.MaxScannedRows, cursor: bytes.Clone(cursor), stopIncl: bytes.Clone(limits.StopKeyInclusive)})
			postingStep++
			switch postingStep {
			case 1:
				// Chunk #1: 1-row anchor-binding probe from cursor=nil to authenticate w.anchor before jumping to hint.
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{2},
					Result: rawdb.StateChangePostingPruneChunkResult{
						NextCursor:  makeWorkerTestPostingCursor(1, 1),
						RowsScanned: 1, RowsDeleted: 1, BytesDeleted: 50,
					},
				}, nil
			case 2:
				// Jumped to hint cleanly with non-zero anchor; saves periodic hint.
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{2},
					Result: rawdb.StateChangePostingPruneChunkResult{
						NextCursor:  makeWorkerTestPostingCursor(7, 1),
						RowsScanned: 3, RowsDeleted: 2, BytesDeleted: 200,
					},
				}, nil
			case 3:
				// Reaches EOF of Phase 1 -> must wrap, NOT complete sweep yet.
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{2},
					Result: rawdb.StateChangePostingPruneChunkResult{
						NextCursor:  makeWorkerTestPostingCursor(9, 1),
						Complete:    true,
						RowsScanned: 2, RowsDeleted: 1, BytesDeleted: 100,
					},
				}, nil
			default:
				// Phase 2 wrapped [nil, hint] completes -> should clear hint and enter directoryPhase.
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{2},
					Result: rawdb.StateChangePostingPruneChunkResult{
						NextCursor:  bytes.Clone(hint),
						Complete:    true,
						RowsScanned: 4, RowsDeleted: 2, BytesDeleted: 200,
					},
				}, nil
			}
		})
	cfg.DirectoryChunk = func(_ context.Context, _ PostingPruneBoundary, _ common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
		calls = append(calls, phaseCall{dir: true, maxRows: limits.MaxScannedRows, cursor: bytes.Clone(cursor), stopIncl: bytes.Clone(limits.StopKeyInclusive)})
		dirStep++
		if dirStep == 1 {
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{2},
				Result: rawdb.StateChangePostingPruneChunkResult{
					NextCursor:  []byte("dir-1"),
					RowsScanned: 5, RowsDeleted: 2, BytesDeleted: 80,
				},
			}, nil
		}
		return PostingPruneChunkOutcome{
			Anchor: common.Hash{2},
			Result: rawdb.StateChangePostingPruneChunkResult{
				NextCursor:  []byte("dir-2"),
				Complete:    true,
				RowsScanned: 3, RowsDeleted: 1, BytesDeleted: 40,
			},
		}, nil
	}
	cfg.LoadCursorHint = func() []byte { return currentHint }
	cfg.SaveCursorHint = func(c []byte) {
		savedHints = append(savedHints, bytes.Clone(c))
		currentHint = bytes.Clone(c)
	}
	cfg.CursorHintSaveEvery = 1

	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })

	// 1: 1-row anchor probe from nil -> jumps to hint for chunk #2
	runPostingWorkerTestChunk(t, w)
	if w.pendingHintJump || w.anchor != (common.Hash{2}) || !bytes.Equal(w.cursor, hint) {
		t.Fatalf("after anchor probe: pending=%v anchor=%x cursor=%x", w.pendingHintJump, w.anchor, w.cursor)
	}
	// 2: Phase 1 chunk from hint
	runPostingWorkerTestChunk(t, w)
	// 3: Phase 1 EOF -> wraps
	runPostingWorkerTestChunk(t, w)
	if w.completed != 0 || !w.wrapped || w.directoryPhase || len(w.cursor) != 0 {
		t.Fatalf("after Phase 1 EOF: completed=%d wrapped=%v dir=%v cursor=%x", w.completed, w.wrapped, w.directoryPhase, w.cursor)
	}
	// 4: Phase 2 wrapped [nil, hint] -> clears hint and enters directoryPhase
	runPostingWorkerTestChunk(t, w)
	if w.completed != 0 || !w.directoryPhase || currentHint != nil || len(w.cursor) != 0 {
		t.Fatalf("after Phase 2 EOF: completed=%d dir=%v hint=%x cursor=%x", w.completed, w.directoryPhase, currentHint, w.cursor)
	}
	// 5: Directory chunk 1
	runPostingWorkerTestChunk(t, w)
	if w.completed != 0 || !bytes.Equal(w.cursor, []byte("dir-1")) {
		t.Fatalf("after dir chunk 1: completed=%d cursor=%q", w.completed, w.cursor)
	}
	// 6: Directory chunk 2 completes entire sweep
	runPostingWorkerTestChunk(t, w)
	if w.completed != 100 || w.counts["sweeps"] != 1 || w.counts["directory/sweeps"] != 1 || w.counts["directory/deleted_rows"] != 3 || w.counts["directory/deleted_bytes"] != 120 {
		t.Fatalf("after dir complete: completed=%d counts=%+v", w.completed, w.counts)
	}
	if len(calls) != 6 || len(calls[0].cursor) != 0 || calls[0].maxRows != 1 ||
		!bytes.Equal(calls[1].cursor, hint) || len(calls[1].stopIncl) != 0 ||
		len(calls[3].cursor) != 0 || !bytes.Equal(calls[3].stopIncl, hint) ||
		!calls[4].dir || len(calls[4].cursor) != 0 || len(calls[4].stopIncl) != 0 {
		t.Fatalf("unexpected phase call sequence: %+v", calls)
	}
	if len(savedHints) < 2 || !bytes.Equal(savedHints[0], makeWorkerTestPostingCursor(7, 1)) || savedHints[len(savedHints)-1] != nil {
		t.Fatalf("unexpected saved hints: %+v", savedHints)
	}
}

func TestPostingPruneWorkerDirectoryUnsupportedCompletesSweepAndInvalidHintIgnored(t *testing.T) {
	boundary := postingWorkerTestBoundary(50, 1)
	var seenCursor []byte
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, _ PostingPruneBoundary, _ common.Hash, cursor []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			seenCursor = bytes.Clone(cursor)
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{1},
				Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 1},
			}, nil
		})
	cfg.LoadCursorHint = func() []byte { return []byte("corrupt-cursor-hint") }
	cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
		return PostingPruneChunkOutcome{DirectoryUnsupported: true}, nil
	}
	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })

	runPostingWorkerTestChunk(t, w) // posting completes
	if len(seenCursor) != 0 || !w.directoryPhase || w.completed != 0 {
		t.Fatalf("unexpected state before directory fallback: seenCursor=%x dir=%v completed=%d", seenCursor, w.directoryPhase, w.completed)
	}
	runPostingWorkerTestChunk(t, w) // directory unsupported -> completes sweep cleanly
	if w.completed != 50 || w.counts["sweeps"] != 1 || w.counts["directory/unsupported"] != 1 || w.directoryPhase {
		t.Fatalf("directory unsupported did not complete sweep: completed=%d counts=%+v dir=%v", w.completed, w.counts, w.directoryPhase)
	}
}

func TestPostingPruneWorkerProofExpiredRefreshesInPlaceWithoutDroppingSweep(t *testing.T) {
	boundary := postingWorkerTestBoundary(100, 1) // ProofHead=200, ProofHash={1}
	postingCalls := 0
	dirCalls := 0
	var seenTargets []PostingPruneBoundary
	var seenAnchors []common.Hash

	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, got PostingPruneBoundary, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			postingCalls++
			seenTargets = append(seenTargets, got)
			seenAnchors = append(seenAnchors, anchor)
			if limits.LiveFilter == nil {
				t.Error("liveFilter missing during posting phase")
			}
			switch postingCalls {
			case 1:
				return PostingPruneChunkOutcome{
					Anchor: got.ProofHash,
					Result: rawdb.StateChangePostingPruneChunkResult{NextCursor: []byte{1}, RowsScanned: 2, RowsDeleted: 1, BytesDeleted: 10},
				}, nil
			case 2, 3:
				if !bytes.Equal(cursor, []byte{1}) {
					t.Errorf("call %d cursor=%x, want 01", postingCalls, cursor)
				}
				return PostingPruneChunkOutcome{ProofExpired: true}, nil
			case 4:
				if !bytes.Equal(cursor, []byte{1}) {
					t.Errorf("resumed call cursor=%x, want 01", cursor)
				}
				return PostingPruneChunkOutcome{
					Anchor: got.ProofHash,
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 2, RowsDeleted: 1, BytesDeleted: 10},
				}, nil
			default:
				t.Fatalf("unexpected posting call %d", postingCalls)
				return PostingPruneChunkOutcome{}, nil
			}
		})
	cfg.DirectoryChunk = func(_ context.Context, got PostingPruneBoundary, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
		dirCalls++
		seenTargets = append(seenTargets, got)
		seenAnchors = append(seenAnchors, anchor)
		if limits.LiveFilter == nil {
			t.Error("liveFilter dropped across proof refresh into directory phase")
		}
		if dirCalls == 1 {
			return PostingPruneChunkOutcome{ProofExpired: true}, nil
		}
		return PostingPruneChunkOutcome{
			Anchor: got.ProofHash,
			Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 3, RowsDeleted: 2, BytesDeleted: 40},
		}, nil
	}
	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })

	// 1: First posting chunk establishes cursor=[1] and anchor={1}.
	runPostingWorkerTestChunk(t, w)
	// 2: ProofExpired before Pruner publishes a fresher ProofHead -> defers calmly.
	runPostingWorkerTestChunk(t, w)
	if w.counts["errors"] != 0 || w.counts["resets"] != 0 || w.counts["deferred/boundary"] != 1 || w.counts["proof_refreshes"] != 0 || !bytes.Equal(w.cursor, []byte{1}) {
		t.Fatalf("unexpected state while waiting for fresher proof: counts=%+v cursor=%x", w.counts, w.cursor)
	}
	// 3: Pruner publishes fresher ProofHead=300; ProofExpired refreshes in place
	//    keeping PrunedThrough=100, cursor=[1], and liveFilter intact.
	boundary = PostingPruneBoundary{PrunedThrough: 150, ProofHead: 300, ProofHash: common.Hash{2}}
	runPostingWorkerTestChunk(t, w)
	if w.counts["errors"] != 0 || w.counts["resets"] != 0 || w.counts["proof_refreshes"] != 1 ||
		w.target != (PostingPruneBoundary{PrunedThrough: 100, ProofHead: 300, ProofHash: common.Hash{2}}) ||
		w.anchor != (common.Hash{2}) || !bytes.Equal(w.cursor, []byte{1}) || w.liveFilter == nil {
		t.Fatalf("proof refresh failed to preserve sweep: target=%+v anchor=%x cursor=%x counts=%+v", w.target, w.anchor, w.cursor, w.counts)
	}
	// 4: Posting finishes and enters directory phase.
	runPostingWorkerTestChunk(t, w)
	if !w.directoryPhase || !w.liveFilterReady {
		t.Fatalf("did not enter directory phase cleanly: dir=%v ready=%v", w.directoryPhase, w.liveFilterReady)
	}
	// 5: Directory phase also refreshes ProofHead=400 in place on ProofExpired.
	boundary = PostingPruneBoundary{PrunedThrough: 180, ProofHead: 400, ProofHash: common.Hash{3}}
	runPostingWorkerTestChunk(t, w)
	if !w.directoryPhase || w.counts["proof_refreshes"] != 2 || w.target.ProofHead != 400 || w.anchor != (common.Hash{3}) {
		t.Fatalf("directory phase proof refresh failed: dir=%v target=%+v anchor=%x counts=%+v", w.directoryPhase, w.target, w.anchor, w.counts)
	}
	// 6: Directory finishes sweep cleanly with zero errors and zero resets.
	runPostingWorkerTestChunk(t, w)
	if w.completed != 100 || w.counts["sweeps"] != 1 || w.counts["directory/sweeps"] != 1 || w.counts["errors"] != 0 || w.counts["resets"] != 0 {
		t.Fatalf("sweep did not finish cleanly after proof refreshes: completed=%d counts=%+v", w.completed, w.counts)
	}
	if seenTargets[3].ProofHead != 300 || seenAnchors[3] != (common.Hash{2}) || seenTargets[5].ProofHead != 400 || seenAnchors[5] != (common.Hash{3}) {
		t.Fatalf("unexpected refreshed targets/anchors: targets=%+v anchors=%x", seenTargets, seenAnchors)
	}

	// Regression fail-closed check: ProofExpired with a regressed boundary resets the sweep.
	boundary = PostingPruneBoundary{PrunedThrough: 200, ProofHead: 500, ProofHash: common.Hash{4}}
	postingCalls = 0
	cfg2 := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, got PostingPruneBoundary, _ common.Hash, _ []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			postingCalls++
			if postingCalls == 1 {
				return PostingPruneChunkOutcome{
					Anchor: got.ProofHash,
					Result: rawdb.StateChangePostingPruneChunkResult{NextCursor: []byte{2}, RowsScanned: 1},
				}, nil
			}
			// Simulate concurrent permission regression arriving by the time ProofExpired is checked.
			boundary = PostingPruneBoundary{PrunedThrough: 150, ProofHead: 550, ProofHash: common.Hash{5}}
			return PostingPruneChunkOutcome{ProofExpired: true}, nil
		})
	w2 := NewPostingPruneWorker(cfg2)
	t.Cleanup(func() { _ = w2.Stop() })
	runPostingWorkerTestChunk(t, w2)
	runPostingWorkerTestChunk(t, w2)
	if w2.target != (PostingPruneBoundary{}) || w2.completed != 0 || w2.counts["resets"] != 1 || w2.counts["proof_refreshes"] != 0 || w2.rejected != boundary {
		t.Fatalf("regressed ProofExpired did not fail closed: target=%+v rejected=%+v completed=%d counts=%+v", w2.target, w2.rejected, w2.completed, w2.counts)
	}
	// 3rd tick with the same regressed boundary must stay rejected/deferred rather than spinning.
	runPostingWorkerTestChunk(t, w2)
	if postingCalls != 2 || w2.counts["deferred/boundary"] == 0 {
		t.Fatalf("regressed boundary spun on 3rd tick: postingCalls=%d counts=%+v", postingCalls, w2.counts)
	}
}
