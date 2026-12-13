package snapshots

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// assertExactMetadataRoutingCoverage verifies that the union of all active
// SegmentMetadataHistoryRouting pages in m contains the EXACT set of active
// (SegmentHistory, SegmentAccessor) pair IDs in m (no lost proofs, no stale
// rows, no uncovered interior holes) and passes strict per-page verification.
func assertExactMetadataRoutingCoverage(t *testing.T, dir string, m *Manifest, excludeFromTx ...uint64) {
	t.Helper()
	ctx := context.Background()
	excluded := make(map[uint64]bool, len(excludeFromTx))
	for _, tx := range excludeFromTx {
		excluded[tx] = true
	}
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	want := make(map[[32]byte]SegmentRef)
	for _, h := range m.Segments {
		if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange || !isStateDomainChangeBinarySegmentPath(h.Path) {
			continue
		}
		if excluded[h.FromTxNum] {
			continue
		}
		a, ok := cfg.HistoryAccessorRef(m, h)
		if !ok {
			t.Fatalf("missing accessor for %s", h.Path)
		}
		want[systemHistoryRoutingPairID(h, a)] = h
	}
	got := make(map[[32]byte]struct{}, len(want))
	for _, ref := range m.Segments {
		if ref.Kind != SegmentMetadataHistoryRouting {
			continue
		}
		if err := CheckMetadataHistoryRouting(dir, ref); err != nil {
			t.Fatalf("CheckMetadataHistoryRouting(%s): %v", ref.Path, err)
		}
		rows, err := readMetadataHistoryRouting(ctx, dir, ref)
		if err != nil {
			t.Fatalf("readMetadataHistoryRouting(%s): %v", ref.Path, err)
		}
		for id := range rows {
			if _, ok := want[id]; !ok {
				t.Fatalf("metadata shard %s retained unexpected/stale pairID %x", ref.Path, id[:8])
			}
			if _, dup := got[id]; dup {
				t.Fatalf("duplicate pairID %x across metadata shards", id[:8])
			}
			got[id] = struct{}{}
		}
	}
	if len(got) != len(want) {
		t.Fatalf("metadata routing covered %d/%d active history pairs", len(got), len(want))
	}
}

func TestCoarseCompactionImbalanceAndSealedBoundaries(t *testing.T) {
	const cap4G = idleHistoryCompactionMaxInputBytes // 4 GiB = 4,294,967,296
	const threshold = cap4G / coarseCompactionLargeSegmentDivisor
	const sealedBoundary = (cap4G * coarseCompactionMaxDominanceRatio) / (coarseCompactionMaxDominanceRatio + 1)

	// Zero cap never rejects.
	if coarseCompactionMetricImbalanced(math.MaxUint64, math.MaxUint64, 0) {
		t.Fatal("zero cap must not report imbalance")
	}
	if coarseCompactionMetricSealed(math.MaxUint64, 0) {
		t.Fatal("zero cap must not report sealed")
	}

	// Below large threshold (256 MiB - 1): even 100:1 is allowed.
	if coarseCompactionMetricImbalanced(threshold-1, threshold, cap4G) {
		t.Fatal("below large threshold must not trigger imbalance")
	}
	// Exact ceiling threshold for non-multiple cap=81: ceil(81/16) = 6, so 5 is NOT large, 6 IS large.
	if coarseCompactionMetricImbalanced(5, 6, 81) {
		t.Fatal("5 < ceil(81/16)=6 should not trigger imbalance")
	}
	if !coarseCompactionMetricImbalanced(6, 7, 81) {
		t.Fatal("6 >= ceil(81/16)=6 with 6:1 ratio should trigger imbalance")
	}

	// At exact 4:1 ratio above threshold: allowed; +1 byte rejected.
	if coarseCompactionMetricImbalanced(1<<30, (1<<30)+(256<<20), cap4G) {
		t.Fatal("exact 4:1 ratio should be allowed")
	}
	if !coarseCompactionMetricImbalanced((1<<30)+1, (1<<30)+(256<<20)+1, cap4G) {
		t.Fatal("exceeding 4:1 ratio should be rejected")
	}
	if !coarseCompactionMetricImbalanced(1<<30, 1<<30, cap4G) {
		t.Fatal("zero otherBytes with large segment should be rejected")
	}

	// Overflow safety at MaxUint64.
	if !coarseCompactionMetricImbalanced(math.MaxUint64-10, math.MaxUint64, math.MaxUint64) {
		t.Fatal("near-MaxUint64 single dominant segment should be rejected without overflow")
	}
	if coarseCompactionMetricImbalanced(math.MaxUint64/2, math.MaxUint64, math.MaxUint64) {
		t.Fatal("balanced 1:1 MaxUint64 segments should be allowed without overflow")
	}

	// Sealed boundary: <= 4/5 of cap is still mergeable, > 4/5 is sealed.
	if coarseCompactionMetricSealed(sealedBoundary, cap4G) {
		t.Fatalf("sealedBoundary=%d should still be unsealed", sealedBoundary)
	}
	if !coarseCompactionMetricSealed(sealedBoundary+1, cap4G) {
		t.Fatalf("sealedBoundary+1=%d should be sealed", sealedBoundary+1)
	}
	// Exact mainnet giant tail (~3.736 GiB = 3826 MiB) is sealed.
	if !coarseCompactionMetricSealed(uint64(3826)<<20, cap4G) {
		t.Fatal("3.736 GiB tail segment must be sealed under 4 GiB cap")
	}
}

func TestStage2GiantTailAntiWriteAmplificationAndSchedulerParity(t *testing.T) {
	type spec struct {
		steps   uint64
		bytes   uint64
		records uint64
	}
	buildCands := func(items ...spec) ([]historyCompactionCandidate, map[string]historyCompactionInputCost) {
		cands := make([]historyCompactionCandidate, len(items))
		costs := make(map[string]historyCompactionInputCost, len(items))
		var tx uint64 = 1
		for i, item := range items {
			p := fmt.Sprintf("history/tail-seg-%04d.seg", i)
			cands[i] = historyCompactionCandidate{
				history: SegmentRef{
					Dataset:          SegmentDatasetStateDomainChange,
					Kind:             SegmentHistory,
					FromTxNum:        tx,
					ToTxNum:          tx + item.steps - 1,
					AggregationSteps: item.steps,
					Size:             item.bytes,
					Path:             p,
				},
			}
			costs[p] = historyCompactionInputCost{
				bytes:   item.bytes,
				records: item.records,
			}
			tx += item.steps
		}
		return cands, costs
	}
	cfg := CompactionConfig{
		MaxSteps:        defaultCompactionMaxSteps,
		MaxInputBytes:   idleHistoryCompactionMaxInputBytes,
		MaxInputRecords: idleHistoryCompactionMaxInputRecords,
		MaxSources:      idleHistoryCompactionMaxSources,
	}

	t.Run("mainnet_giant_irregular_tail_plus_single_leaf_rejected_with_zero_reads", func(t *testing.T) {
		// Exact production incident shape: ~3.736 GiB (3826 MiB, step=232, 123.68M recs) + 26 MiB (step=1, 780k recs).
		cands, costs := buildCands(
			spec{steps: 232, bytes: 3826 << 20, records: 123_680_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
		)
		readCalls := 0
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			readCalls++
			return costs[c.history.Path], nil
		})
		if err != nil || ok {
			t.Fatalf("expected rejection of giant tail + single leaf, got ok=%v sel=%+v err=%v", ok, sel, err)
		}
		if readCalls != 0 {
			t.Fatalf("manifest seal should fail fast with 0 readCost calls, got %d", readCalls)
		}
		if hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return false for rejected giant tail + single leaf")
		}
	})

	t.Run("odd_step_giant_tail_skips_and_merges_trailing_leaves_cleanly", func(t *testing.T) {
		cands, costs := buildCands(
			spec{steps: 233, bytes: 3826 << 20, records: 123_680_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
		)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		})
		if err != nil || !ok {
			t.Fatalf("expected trailing leaves to merge: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 4 {
			t.Fatalf("got len=%d, want 4", len(sel.candidates))
		}
		if sel.aggregationSteps != 4 || sel.candidates[0].history.Path != "history/tail-seg-0001.seg" {
			t.Fatalf("expected clean power-of-two merge of 4 trailing leaves, got steps=%d first=%s",
				sel.aggregationSteps, sel.candidates[0].history.Path)
		}
		if !hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return true when trailing leaves can merge")
		}
	})

	t.Run("medium_tail_below_half_budget_rejects_single_leaf_and_merges_balanced_peer", func(t *testing.T) {
		candsSingle, costsSingle := buildCands(
			spec{steps: 150, bytes: 1536 << 20, records: 45_000_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
		)
		if sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), candsSingle, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costsSingle[c.history.Path], nil
		}); err != nil || ok {
			t.Fatalf("1.5 GiB + 26 MiB should be rejected, got ok=%v sel=%+v err=%v", ok, sel, err)
		}
		if hasPotentialIdleHistoryMerge(candsSingle, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return false for 1.5 GiB + 26 MiB")
		}

		candsTwo, costsTwo := buildCands(
			spec{steps: 151, bytes: 1536 << 20, records: 45_000_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
		)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), candsTwo, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costsTwo[c.history.Path], nil
		})
		if err != nil || !ok {
			t.Fatalf("expected [26M, 26M] merge after 1.5 GiB tail: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 {
			t.Fatalf("got len=%d, want 2", len(sel.candidates))
		}
		if sel.aggregationSteps != 2 || sel.candidates[0].history.Path != "history/tail-seg-0001.seg" {
			t.Fatalf("got steps=%d first=%s, want [seg-0001, seg-0002]", sel.aggregationSteps, sel.candidates[0].history.Path)
		}
		if !hasPotentialIdleHistoryMerge(candsTwo, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return true for [1.5G, 26M, 26M]")
		}

		candsPeer, costsPeer := buildCands(
			spec{steps: 150, bytes: 1536 << 20, records: 45_000_000},
			spec{steps: 16, bytes: 400 << 20, records: 12_000_000},
		)
		sel, ok, err = selectBudgetedCoarseHistoryCompactionRun(context.Background(), candsPeer, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costsPeer[c.history.Path], nil
		})
		if err != nil || !ok || len(sel.candidates) != 2 || sel.aggregationSteps != 166 {
			t.Fatalf("balanced peer [1.5G, 400M] should merge: ok=%v sel=%+v err=%v", ok, sel, err)
		}
		if !hasPotentialIdleHistoryMerge(candsPeer, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return true for balanced [1.5G, 400M]")
		}
	})

	t.Run("irregular_budget_clipped_prefix_not_stranded", func(t *testing.T) {
		// Audit M1 counterexample: [A(100, 2300M, 60M), B(100, 1750M, 45M), C(1, 50M, 1.5M)].
		// A+B+C = 4100 MiB (> 4 GiB), while A+B = 4050 MiB (<= 4 GiB, 200 steps, balanced 1.31:1).
		cands, costs := buildCands(
			spec{steps: 100, bytes: 2300 << 20, records: 60_000_000},
			spec{steps: 100, bytes: 1750 << 20, records: 45_000_000},
			spec{steps: 1, bytes: 50 << 20, records: 1_500_000},
		)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		})
		if err != nil || !ok {
			t.Fatalf("expected balanced prefix A+B to be selected: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 {
			t.Fatalf("got len=%d, want 2", len(sel.candidates))
		}
		if sel.aggregationSteps != 200 || sel.candidates[0].history.Path != "history/tail-seg-0000.seg" || sel.candidates[1].history.Path != "history/tail-seg-0001.seg" {
			t.Fatalf("got steps=%d [%s..%s], want 200 [seg-0000..seg-0001]", sel.aggregationSteps, sel.candidates[0].history.Path, sel.candidates[1].history.Path)
		}
		if !hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return true for [100(2300M), 100(1750M), 1(50M)]")
		}
	})

	t.Run("partial_zero_manifest_sizes_do_not_cause_false_dominance_rejection", func(t *testing.T) {
		// Audit M2 counterexample: A=2500M complete, B has missing history Size=0 and companion Size=100M
		// (actual B=800M, ratio 3.125:1 <= 4). Manifest check must NOT falsely reject on 25:1.
		cands := []historyCompactionCandidate{
			{
				history: SegmentRef{
					Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
					FromTxNum: 1, ToTxNum: 128, AggregationSteps: 128, Size: 2500 << 20, Path: "history/p-0.seg",
				},
			},
			{
				history: SegmentRef{
					Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
					FromTxNum: 129, ToTxNum: 256, AggregationSteps: 128, Size: 0, Path: "history/p-1.seg",
				},
				companions: []SegmentRef{
					{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 129, ToTxNum: 256, Size: 100 << 20, Path: "history/p-1.kv"},
				},
			},
		}
		actual := map[string]historyCompactionInputCost{
			"history/p-0.seg": {bytes: 2500 << 20, records: 40_000_000},
			"history/p-1.seg": {bytes: 800 << 20, records: 20_000_000},
		}
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return actual[c.history.Path], nil
		})
		if err != nil || !ok || len(sel.candidates) != 2 {
			t.Fatalf("incomplete manifest size caused false rejection: ok=%v sel=%+v err=%v", ok, sel, err)
		}
		if !hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must stay conservative (true) on incomplete manifest sizes")
		}
	})

	t.Run("step1_priority_shifted_alignment_parity_between_picker_and_hint", func(t *testing.T) {
		// Audit M3 counterexample: [9(10M), 1(2200M), 1(800M), 1(10M)] + 253 sealed step=1 leaves.
		items := []spec{
			{steps: 9, bytes: 10 << 20, records: 100_000},
			{steps: 1, bytes: 2200 << 20, records: 40_000_000},
			{steps: 1, bytes: 800 << 20, records: 20_000_000},
			{steps: 1, bytes: 10 << 20, records: 100_000},
		}
		for i := 0; i < idleStep1BacklogPriorityThreshold-3; i++ {
			items = append(items, spec{steps: 1, bytes: 3500 << 20, records: 110_000_000})
		}
		cands, costs := buildCands(items...)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		})
		if err != nil || !ok {
			t.Fatalf("expected step-1 priority to select [2200M, 800M]: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 {
			t.Fatalf("got len=%d, want 2", len(sel.candidates))
		}
		if sel.candidates[0].history.Path != "history/tail-seg-0001.seg" || sel.candidates[1].history.Path != "history/tail-seg-0002.seg" {
			t.Fatalf("got [%s, %s], want [seg-0001, seg-0002]", sel.candidates[0].history.Path, sel.candidates[1].history.Path)
		}
		if !hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must agree with step-1 priority picker")
		}
	})

	t.Run("long_all_rejected_runs_stay_linear_and_cancel_promptly", func(t *testing.T) {
		// Audit H2 counterexamples: 2,048 alternating [512(1536M), 512(26M)] AND
		// 2,048 irregular [100(2200M), 100(26M)] where every candidate stays in ONE
		// unsplit contiguous run (not sealed, adjacent sum < 4 GiB) yet NO balanced
		// merge exists anywhere in the run.
		for _, tc := range []struct {
			step  uint64
			large uint64
		}{
			{step: 512, large: 1536 << 20},
			{step: 100, large: 2200 << 20},
		} {
			const n = 2048
			items := make([]spec, n)
			for i := 0; i < n; i++ {
				if i%2 == 0 {
					items[i] = spec{steps: tc.step, bytes: tc.large, records: 45_000_000}
				} else {
					items[i] = spec{steps: tc.step, bytes: 26 << 20, records: 780_000}
				}
			}
			cands, costs := buildCands(items...)
			inspections := 0
			sel, ok, err := selectCoarseHistoryCompactionCore(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
				return costs[c.history.Path], nil
			}, func() {
				inspections++
			})
			if err != nil || ok {
				t.Fatalf("step=%d expected all-rejected ok=false, got ok=%v sel=%+v err=%v", tc.step, ok, sel, err)
			}
			// Bounded linear inspection count (<< O(N^2) = ~2,096,128).
			if inspections > n*16 {
				t.Fatalf("step=%d candidate inspections = %d (want <= %d; quadratic regression!)", tc.step, inspections, n*16)
			}
			if hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
				t.Fatalf("step=%d hasPotentialIdleHistoryMerge must return false for all-rejected run", tc.step)
			}
			// Context cancellation must abort promptly during outer offset scan.
			ctx, cancel := context.WithCancel(context.Background())
			cancelInspections := 0
			_, _, err = selectCoarseHistoryCompactionCore(ctx, cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
				return costs[c.history.Path], nil
			}, func() {
				cancelInspections++
				if cancelInspections >= 10 {
					cancel()
				}
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("step=%d expected context.Canceled, got %v", tc.step, err)
			}
			if cancelInspections > 64 {
				t.Fatalf("step=%d cancellation inspected %d candidates, want <= 64", tc.step, cancelInspections)
			}
		}
	})

	t.Run("record_only_imbalance_rejected_even_when_bytes_balanced", func(t *testing.T) {
		cands, costs := buildCands(
			spec{steps: 100, bytes: 500 << 20, records: 100_000_000},
			spec{steps: 100, bytes: 300 << 20, records: 1_000_000},
		)
		if sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		}); err != nil || ok {
			t.Fatalf("100M vs 1M records should be rejected by record imbalance, got ok=%v sel=%+v err=%v", ok, sel, err)
		}
	})

	t.Run("prefix_before_dominant_giant_still_merges", func(t *testing.T) {
		cands, costs := buildCands(
			spec{steps: 3, bytes: 26 << 20, records: 780_000},
			spec{steps: 3, bytes: 26 << 20, records: 780_000},
			spec{steps: 233, bytes: 2048 << 20, records: 60_000_000},
			spec{steps: 1, bytes: 26 << 20, records: 780_000},
		)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		})
		if err != nil || !ok {
			t.Fatalf("expected prefix [seg-0000, seg-0001] before giant to merge: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 {
			t.Fatalf("got len=%d, want 2", len(sel.candidates))
		}
		if sel.candidates[0].history.Path != "history/tail-seg-0000.seg" || sel.candidates[1].history.Path != "history/tail-seg-0001.seg" {
			t.Fatalf("got %+v, want [seg-0000, seg-0001]", sel)
		}
		if !hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must detect mergeable prefix before giant")
		}
	})

	t.Run("advancing_past_oversized_first_preserves_second_for_valid_pair", func(t *testing.T) {
		cands, costs := buildCands(
			spec{steps: 256, bytes: 2600 << 20, records: 50_000_000},
			spec{steps: 256, bytes: 1600 << 20, records: 30_000_000},
			spec{steps: 256, bytes: 1600 << 20, records: 30_000_000},
		)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		})
		if err != nil || !ok {
			t.Fatalf("expected [seg-0001, seg-0002] to merge after skipping [seg-0000, seg-0001]: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 {
			t.Fatalf("got len=%d, want 2", len(sel.candidates))
		}
		if sel.candidates[0].history.Path != "history/tail-seg-0001.seg" || sel.candidates[1].history.Path != "history/tail-seg-0002.seg" {
			t.Fatalf("got %+v, want [seg-0001, seg-0002]", sel)
		}
		if !hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return true for [2.6G, 1.6G, 1.6G]")
		}
	})

	t.Run("erigon_logical_boundary_alignment_preserved", func(t *testing.T) {
		// Audit Round-2 MEDIUM-1: [2, 4, 4, 1, 1] has logical boundaries 0,2,6,10,11,12.
		// [4,4] starts at logicalStart=2 (2 % 8 != 0), so Erigon alignment MUST select [1,1] at [10,12).
		cands, costs := buildCands(
			spec{steps: 2, bytes: 20 << 20, records: 100_000},
			spec{steps: 4, bytes: 20 << 20, records: 100_000},
			spec{steps: 4, bytes: 20 << 20, records: 100_000},
			spec{steps: 1, bytes: 20 << 20, records: 100_000},
			spec{steps: 1, bytes: 20 << 20, records: 100_000},
		)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		})
		if err != nil || !ok {
			t.Fatalf("expected Erigon-aligned [1,1] selection: ok=%v err=%v", ok, err)
		}
		if len(sel.candidates) != 2 {
			t.Fatalf("got len=%d, want 2", len(sel.candidates))
		}
		if sel.aggregationSteps != 2 || sel.candidates[0].history.Path != "history/tail-seg-0003.seg" || sel.candidates[1].history.Path != "history/tail-seg-0004.seg" {
			t.Fatalf("got steps=%d [%s..%s], want 2 [seg-0003..seg-0004] (Erigon alignment)", sel.aggregationSteps, sel.candidates[0].history.Path, sel.candidates[1].history.Path)
		}
	})

	t.Run("non_power_of_two_min_eq_max_steps_still_selects", func(t *testing.T) {
		// Audit Round-2/3 MEDIUM-2: MinSteps=MaxSteps=3 AND MinSteps=MaxSteps=MaxSources=65 (> 64).
		for _, n := range []uint64{3, 65} {
			items := make([]spec, n+1)
			for i := range items {
				items[i] = spec{steps: 1, bytes: 10 << 20, records: 100_000}
			}
			cands, costs := buildCands(items...)
			cfgN := cfg
			cfgN.MaxSteps = n
			cfgN.MaxSources = n
			sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, n, n, cfgN, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
				return costs[c.history.Path], nil
			})
			if err != nil || !ok {
				t.Fatalf("MinSteps=MaxSteps=MaxSources=%d failed: ok=%v err=%v", n, ok, err)
			}
			if uint64(len(sel.candidates)) != n || sel.aggregationSteps != n {
				t.Fatalf("n=%d got len=%d steps=%d, want %d/%d", n, len(sel.candidates), sel.aggregationSteps, n, n)
			}
		}
	})

	t.Run("cancellation_observed_on_final_manifest_rejection", func(t *testing.T) {
		// Audit Round-2 LOW-2: canceling during the last inspection of a 2-candidate rejected run must return context.Canceled.
		cands, costs := buildCands(
			spec{steps: 512, bytes: 1536 << 20, records: 45_000_000},
			spec{steps: 512, bytes: 26 << 20, records: 780_000},
		)
		ctx, cancel := context.WithCancel(context.Background())
		seen := 0
		_, ok, err := selectCoarseHistoryCompactionCore(ctx, cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		}, func() {
			seen++
			if seen == 2 {
				cancel()
			}
		})
		if ok || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on final rejection, got ok=%v err=%v", ok, err)
		}
	})

	t.Run("small_early_chain_segments_below_threshold_still_merge_despite_ratio", func(t *testing.T) {
		cands, costs := buildCands(
			spec{steps: 512, bytes: 30 << 20, records: 100_000},
			spec{steps: 512, bytes: 2 << 20, records: 5_000},
		)
		sel, ok, err := selectBudgetedCoarseHistoryCompactionRun(context.Background(), cands, 2, defaultCompactionMaxSteps, cfg, func(c historyCompactionCandidate) (historyCompactionInputCost, error) {
			return costs[c.history.Path], nil
		})
		if err != nil || !ok || len(sel.candidates) != 2 || sel.aggregationSteps != 1024 {
			t.Fatalf("small early-chain segments (< 256 MiB) should merge freely: ok=%v sel=%+v err=%v", ok, sel, err)
		}
		if !hasPotentialIdleHistoryMerge(cands, defaultCompactionMaxSteps, true) {
			t.Fatal("hasPotentialIdleHistoryMerge must return true for small early-chain pair")
		}
	})
}

func TestStage2IdleGenSuppressesRepeatedNoCandidateWakeups(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	// Two mergeable segments: when one is transiently proof-protected (Audit LOW-3),
	// a clean no-candidate pass MUST NOT poison historyCompactIdleGen.
	refs := append(
		writeFastV6TestSegment(t, dir, 1, 1, binaryStateDomainChange(1, 1, 1, "only-1")),
		writeFastV6TestSegment(t, dir, 2, 2, binaryStateDomainChange(2, 2, 1, "only-2"))...,
	)
	if err := PublishManifest(dir, NewManifest(1, 2, refs)); err != nil {
		t.Fatal(err)
	}
	r := NewRunner(&priorityCompactionTestChain{idle: true}, Config{
		Dir:                dir,
		Enabled:            true,
		HistoryDataset:     SegmentDatasetStateDomainChange,
		HistoryCatchupMode: HistoryCatchupThroughput,
		CompactMaxSteps:    defaultCompactionMaxSteps,
		HeavyWorkGate:      maintenance.NewHeavyWorkGate(),
		MetricsNamespace:   "test/" + strings.ReplaceAll(t.Name(), "/", "_") + "/",
	})
	t.Cleanup(r.cancel)

	// 1. Transient staging proof excludes segment [1..1]: compaction sees 1 candidate,
	// returns non-merged with proofFiltered=true, and MUST NOT cache historyCompactIdleGen.
	releaseProof, admitted, err := claimHistoryProofRange(dir, 1, 1, false)
	if err != nil || !admitted {
		t.Fatalf("claimHistoryProofRange: admitted=%v err=%v", admitted, err)
	}
	res, err := r.compactHistory(ctx, false)
	if err != nil || res.Merged {
		releaseProof()
		t.Fatalf("proof-protected compactHistory = %+v err=%v, want non-merged nil", res, err)
	}
	if r.compactionBudget.historyCompactIdleGen != 0 {
		releaseProof()
		t.Fatalf("transient proof protection poisoned historyCompactIdleGen=%d", r.compactionBudget.historyCompactIdleGen)
	}
	releaseProof()

	// After proof release on the SAME manifest generation, readiness immediately sees mergeable [1..2].
	pot, err := r.hasPotentialIdleCompaction(time.Now())
	if err != nil || !pot {
		t.Fatalf("hasPotentialIdleCompaction after proof release = %v err=%v, want true/nil", pot, err)
	}

	// 2. Now merge [1..2] -> 1 segment, then verify a true non-proof-filtered no-candidate
	// pass caches historyCompactIdleGen == m.Generation and suppresses further scans until gen advances.
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	resMerge, err := r.compactHistory(ctx, false)
	if err != nil || !resMerge.Merged {
		t.Fatalf("merge [1..2]: %+v err=%v", resMerge, err)
	}
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	resIdle, err := r.compactHistory(ctx, false)
	if err != nil || resIdle.Merged {
		t.Fatalf("post-merge idle pass = %+v err=%v, want non-merged nil", resIdle, err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if r.compactionBudget.historyCompactIdleGen != m.Generation {
		t.Fatalf("historyCompactIdleGen = %d, want %d", r.compactionBudget.historyCompactIdleGen, m.Generation)
	}
}

func TestMetadataHistoryRoutingInteriorAndStraddleRepairPreservesSurvivingRows(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0xD4)

	var refs []SegmentRef
	for tx := uint64(1); tx <= 12; tx++ {
		changes := []*rawdb.StateDomainChange{
			binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("acct-%d", tx)),
		}
		if tx == 2 || tx == 7 || tx == 11 {
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  common.Hash{byte(tx)},
				TxNum:      tx,
				Seq:        2,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractMetadata,
				Key:        []byte(fmt.Sprintf("meta-%d", tx)),
				PrevExists: true,
				Prev:       []byte(fmt.Sprintf("val-%d", tx)),
			})
		}
		refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, changes...)...)
	}
	if err := PublishManifest(dir, NewManifest(1, 12, refs)); err != nil {
		t.Fatal(err)
	}

	// Build 1 consolidated metadata-routing shard covering all 12 segments [1..12].
	mInit, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	m0 := addMetadataRouting(t, dir, mInit, 256)
	idx0, _ := manifestMetadataRoutingRows(manifestLookupView(m0))
	if len(idx0) != 1 {
		t.Fatalf("initial metadata shards = %d, want 1", len(idx0))
	}
	if m0.Segments[idx0[0]].Rows != 12 {
		t.Fatalf("initial metadata shard rows = %d, want 12", m0.Segments[idx0[0]].Rows)
	}
	assertExactMetadataRoutingCoverage(t, dir, m0)

	// 1. Genuine interior compaction in the middle of [1..12]: replace [5..5]+[6..6]
	// with a compacted [5..6] segment (leaving [1..4] and [7..12] untouched).
	interiorRefs := writeFastV6TestSegment(t, dir, 5, 6,
		binaryStateDomainChange(5, 5, 1, "acct-5"),
		binaryStateDomainChange(6, 6, 1, "acct-6"),
	)
	if _, err := NewAggregator(dir).Integrate(1, 12, interiorRefs); err != nil {
		t.Fatal(err)
	}
	if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("interior repair refresh: built=%v err=%v", built, err)
	}
	m1, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	idx1, _ := manifestMetadataRoutingRows(manifestLookupView(m1))
	if len(idx1) != 1 {
		t.Fatalf("after interior repair shards = %d, want 1", len(idx1))
	}
	shard1 := m1.Segments[idx1[0]]
	if shard1.FromTxNum != 1 || shard1.ToTxNum != 12 || shard1.Rows != 11 {
		t.Fatalf("after interior repair shard = %+v, want [1..12] rows=11", shard1)
	}
	assertExactMetadataRoutingCoverage(t, dir, m1)

	// 2. Leading-edge compaction ([1..2]) AFTER cursor advanced past [5..6] must
	// wrap cursor within the SAME call (M7) and repair [1..2] in place.
	if comp, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       2,
		DeleteObsolete: false,
	}); err != nil || !comp.Merged {
		t.Fatalf("compact [1..2]: %+v err=%v", comp, err)
	}
	if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("leading-edge single-call wrap repair refresh: built=%v err=%v", built, err)
	}
	m1b, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	idx1b, _ := manifestMetadataRoutingRows(manifestLookupView(m1b))
	if len(idx1b) != 1 {
		t.Fatalf("after leading-edge repair shards = %d, want 1", len(idx1b))
	}
	if shard1b := m1b.Segments[idx1b[0]]; shard1b.FromTxNum != 1 || shard1b.ToTxNum != 12 || shard1b.Rows != 10 {
		t.Fatalf("after leading-edge repair shard = %+v, want [1..12] rows=10", shard1b)
	}
	assertExactMetadataRoutingCoverage(t, dir, m1b)

	// 3. Straddle-tail compaction: replace [12..12]+[13..13] with a single [12..13]
	// segment straddling maxCoveredToTx=12.
	straddleChanges := []*rawdb.StateDomainChange{
		binaryStateDomainChange(12, 12, 1, "acct-12"),
		binaryStateDomainChange(13, 13, 1, "acct-13"),
		{
			BlockNum:   13,
			BlockHash:  common.Hash{13},
			TxNum:      13,
			Seq:        2,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 1,
			Domain:     kvdomains.ContractMetadata,
			Key:        []byte("meta-13"),
			PrevExists: true,
			Prev:       []byte("val-13"),
		},
	}
	straddleRefs := writeFastV6TestSegment(t, dir, 12, 13, straddleChanges...)
	if _, err := NewAggregator(dir).Integrate(1, 13, straddleRefs); err != nil {
		t.Fatal(err)
	}
	if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("straddle repair refresh: built=%v err=%v", built, err)
	}
	m2, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	idx2, _ := manifestMetadataRoutingRows(manifestLookupView(m2))
	if len(idx2) != 1 {
		t.Fatalf("after straddle repair shards = %d, want 1", len(idx2))
	}
	shard2 := m2.Segments[idx2[0]]
	if shard2.FromTxNum != 1 || shard2.ToTxNum != 13 || shard2.Rows != 10 {
		t.Fatalf("after straddle repair shard = %+v, want [1..13] rows=10", shard2)
	}
	assertExactMetadataRoutingCoverage(t, dir, m2)
	// Follow-up refresh must be a clean no-op.
	if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || built {
		t.Fatalf("post-repair follow-up refresh should be no-op, got built=%v err=%v", built, err)
	}

	// Verify end-to-end authoritative lookups across preserved + repaired segments.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-2")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-7")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-11")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-13")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-missing")},
	}
	got, err := mgr.FirstStateDomainChangesContext(ctx, 1, 13, queries)
	if err != nil {
		t.Fatalf("FirstStateDomainChangesContext: %v", err)
	}
	wantVals := []string{"val-2", "val-7", "val-11", "val-13"}
	for i, want := range wantVals {
		if got[i] == nil || string(got[i].Prev) != want {
			t.Fatalf("query %d = %+v, want %q", i, got[i], want)
		}
	}
	if got[4] != nil {
		t.Fatalf("absent query = %+v, want nil", got[4])
	}
}

func TestMetadataHistoryRoutingPostRenameSyncFailurePreservesLiveFiles(t *testing.T) {
	// Audit H1 P0 regression: if directory sync fails AFTER atomic rename of
	// manifest.json, cleanup must NOT delete newly built routing files that the
	// live on-disk manifest already references.
	ctx := context.Background()
	dir := t.TempDir()
	var refs []SegmentRef
	for tx := uint64(1); tx <= 65; tx++ {
		refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("sync-%d", tx)))...)
	}
	if err := PublishManifest(dir, NewManifest(1, 65, refs)); err != nil {
		t.Fatal(err)
	}

	origSync := manifestPublishSyncDir
	manifestPublishSyncDir = func(path string) error {
		return os.ErrPermission
	}
	t.Cleanup(func() { manifestPublishSyncDir = origSync })

	built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false)
	if built || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected post-rename sync failure error, got built=%v err=%v", built, err)
	}

	// Restore sync and verify the renamed live manifest still has every routing file intact.
	manifestPublishSyncDir = origSync
	live, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest after post-rename sync failure: %v", err)
	}
	idx, _ := manifestMetadataRoutingRows(manifestLookupView(live))
	if len(idx) == 0 {
		t.Fatal("live manifest lost metadata routing ref after post-rename sync failure")
	}
	assertExactMetadataRoutingCoverage(t, dir, live)
}

func TestMetadataHistoryRoutingUnsupportedTailDoesNotStarveInteriorAndSupersededCorruptSkipped(t *testing.T) {
	ctx := context.Background()

	t.Run("unsupported_tail_does_not_starve_interior_repair", func(t *testing.T) {
		// Audit M5 regression: [1..12] covered, [5..6] compacted, tail [13] unsupported (version 0).
		dir := t.TempDir()
		var refs []SegmentRef
		for tx := uint64(1); tx <= 12; tx++ {
			refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("m5-%d", tx)))...)
		}
		if err := PublishManifest(dir, NewManifest(1, 12, refs)); err != nil {
			t.Fatal(err)
		}
		m0, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		_ = addMetadataRouting(t, dir, m0, 256)

		// Compact interior [5..6] and append an unsupported tail [13] (accessor version 0).
		interiorRefs := writeFastV6TestSegment(t, dir, 5, 6,
			binaryStateDomainChange(5, 5, 1, "m5-5"),
			binaryStateDomainChange(6, 6, 1, "m5-6"),
		)
		tailRefs := writeFastV6TestSegment(t, dir, 13, 13, binaryStateDomainChange(13, 13, 1, "m5-13"))
		for i := range tailRefs {
			if tailRefs[i].Kind != SegmentAccessor {
				continue
			}
			p := filepath.Join(dir, tailRefs[i].Path)
			data, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			binary.BigEndian.PutUint32(data[8:12], 0) // unsupported version
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatal(err)
			}
			tailRefs[i].Checksum = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
		}
		if _, err := NewAggregator(dir).Integrate(1, 13, append(interiorRefs, tailRefs...)); err != nil {
			t.Fatal(err)
		}

		// Reset cursor to test direct single-call fallback from unsupported tail to interior [5..6].
		metadataRoutingRefreshCursor.Lock()
		metadataRoutingRefreshCursor.dir = dir
		metadataRoutingRefreshCursor.nextTx = 0
		metadataRoutingRefreshCursor.urgentCoalesceYield = false
		metadataRoutingRefreshCursor.Unlock()

		built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false)
		if err != nil || !built {
			t.Fatalf("unsupported tail starved interior repair: built=%v err=%v", built, err)
		}
		mAfter, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		assertExactMetadataRoutingCoverage(t, dir, mAfter, 13)
	})

	t.Run("unsupported_tail_exhausting_budget_advances_cursor_to_supported_tail", func(t *testing.T) {
		// Audit Round-2 MEDIUM-4 regression: when unsupported tail sources [13..14]
		// exhaust work.bytes, the interior fallback must NOT reset nextTx back to 0;
		// nextTx must advance to 15 so pass 2 immediately covers supported tail [15].
		dir := t.TempDir()
		var refs []SegmentRef
		for tx := uint64(1); tx <= 12; tx++ {
			refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("m4t-%d", tx)))...)
		}
		if err := PublishManifest(dir, NewManifest(1, 12, refs)); err != nil {
			t.Fatal(err)
		}
		m0, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		_ = addMetadataRouting(t, dir, m0, 256)

		interiorRefs := writeFastV6TestSegment(t, dir, 5, 6,
			binaryStateDomainChange(5, 5, 1, "m4t-5"),
			binaryStateDomainChange(6, 6, 1, "m4t-6"),
		)
		var extraRefs []SegmentRef
		extraRefs = append(extraRefs, interiorRefs...)
		var unsupSize uint64
		for tx := uint64(13); tx <= 14; tx++ {
			tRefs := writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("m4t-%d", tx)))
			for i := range tRefs {
				if tRefs[i].Kind != SegmentAccessor {
					continue
				}
				p := filepath.Join(dir, tRefs[i].Path)
				data, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				binary.BigEndian.PutUint32(data[8:12], 0)
				if err := os.WriteFile(p, data, 0o600); err != nil {
					t.Fatal(err)
				}
				tRefs[i].Checksum = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
				unsupSize += tRefs[i].Size
			}
			extraRefs = append(extraRefs, tRefs...)
		}
		extraRefs = append(extraRefs, writeFastV6TestSegment(t, dir, 15, 15, binaryStateDomainChange(15, 15, 1, "m4t-15"))...)
		m1, err := NewAggregator(dir).Integrate(1, 15, extraRefs)
		if err != nil {
			t.Fatal(err)
		}

		// Budget equals exact size of unsupported [13..14]: pass 1 exhausts budget on [13..14]
		// and MUST advance nextTx to 15 (NOT reset to 0).
		var next uint64
		_, built1, _, err := buildMetadataHistoryRoutingPagesInternal(ctx, dir, m1, 256, 0, &next, smallSystemRoutingWorkLimit{bytes: unsupSize}, 0, false, false)
		if err != nil || built1 {
			t.Fatalf("pass 1 expected built=false err=nil, got built=%v err=%v", built1, err)
		}
		if next != 15 {
			t.Fatalf("pass 1 reset cursor to %d, want 15 so supported tail [15] is reached on pass 2", next)
		}
		// Pass 2 starting at next=15 immediately covers supported tail [15].
		builtRefs2, built2, _, err := buildMetadataHistoryRoutingPagesInternal(ctx, dir, m1, 256, next, &next, smallSystemRoutingWorkLimit{bytes: unsupSize}, 0, false, false)
		if err != nil || !built2 || len(builtRefs2) != 1 || builtRefs2[0].FromTxNum != 15 || builtRefs2[0].ToTxNum != 15 {
			t.Fatalf("pass 2 failed to cover supported tail [15]: refs=%+v built=%v err=%v", builtRefs2, built2, err)
		}
	})

	t.Run("mixed_unsupported_interior_and_tail_reaches_supported_interior_under_maxNew_2", func(t *testing.T) {
		// Audit Round-3/4/5 MEDIUM-4 regressions:
		//   Case A: maxNew=2, unlimited bytes, unsupported [1,2,3,6], supported interior [4], covered [5].
		//   Case B: maxNew=2, unlimited bytes, unsupported [1,2,3,6,7], supported interior [4], covered [5].
		//   Case C: maxNew=2, partial byte budget = singleAccessorSize+1 (1B remaining after tail!),
		//           unsupported [1,2,3,6,7], supported interior [4], covered [5].
		for _, tc := range []struct {
			name        string
			maxTx       uint64
			partialByte bool
		}{
			{name: "single_tail_maxNew2", maxTx: 6, partialByte: false},
			{name: "dual_tail_maxNew2", maxTx: 7, partialByte: false},
			{name: "dual_tail_partial_byte_budget", maxTx: 7, partialByte: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				var refs []SegmentRef
				var oneAccSize uint64
				for tx := uint64(1); tx <= tc.maxTx; tx++ {
					segRefs := writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("mix-%s-%d", tc.name, tx)))
					for i := range segRefs {
						if segRefs[i].Kind != SegmentAccessor {
							continue
						}
						if oneAccSize == 0 {
							oneAccSize = segRefs[i].Size
						}
						if tx == 1 || tx == 2 || tx == 3 || tx >= 6 {
							p := filepath.Join(dir, segRefs[i].Path)
							data, err := os.ReadFile(p)
							if err != nil {
								t.Fatal(err)
							}
							binary.BigEndian.PutUint32(data[8:12], 0)
							if err := os.WriteFile(p, data, 0o600); err != nil {
								t.Fatal(err)
							}
							segRefs[i].Checksum = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
						}
					}
					refs = append(refs, segRefs...)
				}
				if err := PublishManifest(dir, NewManifest(1, tc.maxTx, refs)); err != nil {
					t.Fatal(err)
				}
				m, err := LoadProductionManifest(dir)
				if err != nil {
					t.Fatal(err)
				}
				// Seed existing coverage strictly on [5].
				next5 := uint64(5)
				p5, built5, err := buildMetadataHistoryRoutingWithOptions(ctx, dir, m, 1, 5, &next5, smallSystemRoutingWorkLimit{}, 0)
				if err != nil || !built5 || p5.FromTxNum != 5 || p5.ToTxNum != 5 {
					t.Fatalf("seed [5]: ref=%+v built=%v err=%v", p5, built5, err)
				}
				m, err = NewAggregator(dir).Integrate(1, tc.maxTx, []SegmentRef{p5})
				if err != nil {
					t.Fatal(err)
				}
				work := smallSystemRoutingWorkLimit{}
				if tc.partialByte {
					work.bytes = oneAccSize + 1 // leaves 1 byte after 1 accessor, blocking 2nd accessor!
				}
				interiorCur := uint64(0)
				tailCur := uint64(0)
				repaired4 := false
				for pass := 1; pass <= 20; pass++ {
					nextInt := interiorCur
					nextTail := tailCur
					outRefs, built, _, err := buildMetadataHistoryRoutingPagesWithCursors(ctx, dir, m, 2, interiorCur, &nextInt, tailCur, &nextTail, work, 0, false, false)
					if err != nil {
						t.Fatalf("pass %d: %v", pass, err)
					}
					interiorCur = nextInt
					tailCur = nextTail
					if built {
						if len(outRefs) != 1 || outRefs[0].FromTxNum != 4 || outRefs[0].ToTxNum != 4 {
							t.Fatalf("pass %d unexpected built refs: %+v", pass, outRefs)
						}
						repaired4 = true
						break
					}
				}
				if !repaired4 {
					t.Fatalf("supported interior [4] starved across 20 passes (interiorCur=%d tailCur=%d)", interiorCur, tailCur)
				}
			})
		}
	})

	t.Run("completely_superseded_corrupt_old_pages_do_not_block_coalesce_or_repair", func(t *testing.T) {
		// Audit Round-2 MEDIUM-5 + L3 regression: 8 one-row pages (>= coalesce threshold 8).
		// Compact [1..2] and corrupt the completely superseded old files for [1] and [2].
		// Idle refresh hits coalescing FIRST; neither coalescing nor repair may fail on
		// those completely superseded corrupt files.
		dir := t.TempDir()
		var refs []SegmentRef
		for tx := uint64(1); tx <= 8; tx++ {
			refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("l3-%d", tx)))...)
		}
		if err := PublishManifest(dir, NewManifest(1, 8, refs)); err != nil {
			t.Fatal(err)
		}
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		var oneRowPages []SegmentRef
		for tx := uint64(1); tx <= 8; tx++ {
			next := tx
			pRef, built, err := buildMetadataHistoryRoutingWithOptions(ctx, dir, m, 1, tx, &next, smallSystemRoutingWorkLimit{}, 0)
			if err != nil || !built {
				t.Fatalf("build 1-row page %d: built=%v err=%v", tx, built, err)
			}
			oneRowPages = append(oneRowPages, pRef)
		}
		m, err = NewAggregator(dir).Integrate(1, 8, oneRowPages)
		if err != nil {
			t.Fatal(err)
		}
		// Compact [1..2], then corrupt the completely superseded old pages for [1] and [2].
		merged := writeFastV6TestSegment(t, dir, 1, 2,
			binaryStateDomainChange(1, 1, 1, "l3-1"),
			binaryStateDomainChange(2, 2, 1, "l3-2"),
		)
		m, err = NewAggregator(dir).Integrate(1, 8, merged)
		if err != nil {
			t.Fatal(err)
		}
		for _, ref := range m.Segments {
			if ref.Kind == SegmentMetadataHistoryRouting && ref.ToTxNum <= 2 {
				if err := os.WriteFile(filepath.Join(dir, ref.Path), []byte("corrupt"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
		// Pass 1 coalesces [1..8] (skipping superseded corrupt [1] and [2] without reading them);
		// Pass 2 repairs [1..2] in place and preserves [3..8].
		if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
			t.Fatalf("coalesce pass failed on superseded corrupt pages: built=%v err=%v", built, err)
		}
		if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
			t.Fatalf("repair pass failed after coalescing: built=%v err=%v", built, err)
		}
		mAfter, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		assertExactMetadataRoutingCoverage(t, dir, mAfter)
	})

	t.Run("active_range_lookup_fallback_without_optional_table", func(t *testing.T) {
		// Audit M4 Case A: verify buildActiveMetadataHistoryRangeLookup fallback path
		// (when manifest.lookup/historySources is nil) preserves exact active sources.
		dir := t.TempDir()
		var refs []SegmentRef
		for tx := uint64(1); tx <= 4; tx++ {
			refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("m4-%d", tx)))...)
		}
		m := NewManifest(1, 4, refs)
		// Force table == nil by calling helper on a plain unindexed Manifest (m.lookup == nil).
		cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		lookupByID, hasUntouched := buildActiveMetadataHistoryRangeLookup(m, cfg, 1, 4)
		built := make(map[[32]byte]metadataRoutingActiveEntry)
		for _, h := range m.Segments {
			if h.Kind != SegmentHistory {
				continue
			}
			a, ok := cfg.HistoryAccessorRef(m, h)
			if !ok {
				t.Fatal("missing accessor")
			}
			id := systemHistoryRoutingPairID(h, a)
			gotH, found := lookupByID(id)
			if !found || gotH.Path != h.Path {
				t.Fatalf("fallback lookup missed %s", h.Path)
			}
			if h.FromTxNum <= 2 {
				built[id] = metadataRoutingActiveEntry{id: id, from: h.FromTxNum, to: h.ToTxNum}
			}
		}
		if hasUntouched(1, 2, built) {
			t.Fatal("range [1..2] fully in built should report hasUntouched=false")
		}
		if !hasUntouched(1, 4, built) {
			t.Fatal("range [1..4] with [3..4] untouched should report hasUntouched=true")
		}
	})
}

func TestMetadataHistoryRoutingShardSplitAndUrgentCoalesceAndMergeableHint(t *testing.T) {
	ctx := context.Background()

	// 1. Verify idle budget constants sized for Stage-2 coarse .kv accessors.
	if metadataRoutingIdleMaxBytes < 16<<30 {
		t.Fatalf("metadataRoutingIdleMaxBytes = %d, want >= 16 GiB", metadataRoutingIdleMaxBytes)
	}
	if smallSystemRoutingIdleMaxBytes < 8<<30 {
		t.Fatalf("smallSystemRoutingIdleMaxBytes = %d, want >= 8 GiB", smallSystemRoutingIdleMaxBytes)
	}

	// 2. Multi-shard split helper emits disjoint sorted shards cleanly.
	splitDir := t.TempDir()
	var entries []metadataRoutingActiveEntry
	for i := uint64(1); i <= 7; i++ {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], i)
		entries = append(entries, metadataRoutingActiveEntry{
			id:   sha256.Sum256(buf[:]),
			from: i * 10,
			to:   i*10 + 9,
		})
	}
	refs, err := writeMetadataHistoryRoutingShards(ctx, splitDir, nil, entries, 3)
	if err != nil {
		t.Fatalf("writeMetadataHistoryRoutingShards: %v", err)
	}
	if len(refs) != 3 {
		t.Fatalf("split shards = %d, want 3 (3+3+1)", len(refs))
	}
	if refs[0].FromTxNum != 10 || refs[0].ToTxNum != 39 || refs[0].Rows != 3 ||
		refs[1].FromTxNum != 40 || refs[1].ToTxNum != 69 || refs[1].Rows != 3 ||
		refs[2].FromTxNum != 70 || refs[2].ToTxNum != 79 || refs[2].Rows != 1 {
		t.Fatalf("unexpected split shards: %+v", refs)
	}

	// 3. Urgent coalesce safety valve collapses >= 64 rows=1 pages even while
	// an uncovered tail segment exists, then covers the tail on the next pass.
	dir := t.TempDir()
	const smallCount = metadataRoutingCoalesceUrgentExcess
	var segs []SegmentRef
	for tx := uint64(1); tx <= uint64(smallCount); tx++ {
		segs = append(segs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("u-%d", tx)))...)
	}
	if err := PublishManifest(dir, NewManifest(1, uint64(smallCount), segs)); err != nil {
		t.Fatal(err)
	}
	var tinyPages []SegmentRef
	mInit, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	for tx := uint64(1); tx <= uint64(smallCount); tx++ {
		next := tx
		pageRef, built, err := buildMetadataHistoryRoutingWithOptions(ctx, dir, mInit, 1, tx, &next, smallSystemRoutingWorkLimit{}, 0)
		if err != nil || !built || pageRef.Rows != 1 {
			t.Fatalf("build tiny page %d: ref=%+v built=%v err=%v", tx, pageRef, built, err)
		}
		tinyPages = append(tinyPages, pageRef)
	}
	tailSegs := writeFastV6TestSegment(t, dir, uint64(smallCount+1), uint64(smallCount+1), binaryStateDomainChange(uint64(smallCount+1), uint64(smallCount+1), 1, "tail"))
	if _, err := NewAggregator(dir).Integrate(1, uint64(smallCount+1), append(tinyPages, tailSegs...)); err != nil {
		t.Fatal(err)
	}

	// Pass 1: severe fragmentation (>= 64 mergeable pages) triggers immediate coalesce despite uncovered tail.
	if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("urgent coalesce pass 1: built=%v err=%v", built, err)
	}
	mAfter1, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	idxAfter1, _ := manifestMetadataRoutingRows(manifestLookupView(mAfter1))
	if len(idxAfter1) != 1 {
		t.Fatalf("after urgent coalesce got %d shards, want 1", len(idxAfter1))
	}
	if s1 := mAfter1.Segments[idxAfter1[0]]; s1.Rows != uint64(smallCount) || s1.ToTxNum != uint64(smallCount) {
		t.Fatalf("after urgent coalesce shard = %+v, want [1..%d] rows=%d", s1, smallCount, smallCount)
	}

	// Pass 2: covers uncovered tail segment [65..65] (and yields urgentCoalesce if more remained).
	if built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false); err != nil || !built {
		t.Fatalf("tail catch-up pass 2: built=%v err=%v", built, err)
	}
	mAfter2, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	idxAfter2, _ := manifestMetadataRoutingRows(manifestLookupView(mAfter2))
	if len(idxAfter2) != 2 {
		t.Fatalf("after pass 2 expected 2 shards, got %d", len(idxAfter2))
	}
	if mAfter2.Segments[idxAfter2[1]].FromTxNum != uint64(smallCount+1) {
		t.Fatalf("after pass 2 tail shard = %+v, want from=%d", mAfter2.Segments[idxAfter2[1]], smallCount+1)
	}
	assertExactMetadataRoutingCoverage(t, dir, mAfter2)

	// 4. Urgent coalesce 1:1 alternation with tail (Audit M6 + LOW-5): with >= 64
	// mergeable pages STILL present and urgentCoalesceYield armed, a busy no-op must
	// NOT consume the yield flag, and the next idle refresh MUST yield to the tail.
	{
		dirAlt := t.TempDir()
		var altSegs []SegmentRef
		for tx := uint64(1); tx <= uint64(smallCount); tx++ {
			altSegs = append(altSegs, writeFastV6TestSegment(t, dirAlt, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("alt-%d", tx)))...)
		}
		if err := PublishManifest(dirAlt, NewManifest(1, uint64(smallCount), altSegs)); err != nil {
			t.Fatal(err)
		}
		mAlt, err := LoadProductionManifest(dirAlt)
		if err != nil {
			t.Fatal(err)
		}
		var altPages []SegmentRef
		for tx := uint64(1); tx <= uint64(smallCount); tx++ {
			next := tx
			pRef, built, err := buildMetadataHistoryRoutingWithOptions(ctx, dirAlt, mAlt, 1, tx, &next, smallSystemRoutingWorkLimit{}, 0)
			if err != nil || !built {
				t.Fatalf("build alt page %d: built=%v err=%v", tx, built, err)
			}
			altPages = append(altPages, pRef)
		}
		altTail := writeFastV6TestSegment(t, dirAlt, uint64(smallCount+1), uint64(smallCount+1), binaryStateDomainChange(uint64(smallCount+1), uint64(smallCount+1), 1, "alt-tail"))
		if _, err := NewAggregator(dirAlt).Integrate(1, uint64(smallCount+1), append(altPages, altTail...)); err != nil {
			t.Fatal(err)
		}
		metadataRoutingRefreshCursor.Lock()
		metadataRoutingRefreshCursor.dir = dirAlt
		metadataRoutingRefreshCursor.nextTx = 0
		metadataRoutingRefreshCursor.urgentCoalesceYield = true
		metadataRoutingRefreshCursor.Unlock()

		// Busy no-op (1 tail source < 64) MUST NOT clear urgentCoalesceYield (LOW-5).
		if built, err := refreshMetadataHistoryRoutingContext(ctx, dirAlt, true); err != nil || built {
			t.Fatalf("busy no-op: built=%v err=%v, want false/nil", built, err)
		}
		metadataRoutingRefreshCursor.Lock()
		stillArmed := metadataRoutingRefreshCursor.urgentCoalesceYield
		metadataRoutingRefreshCursor.Unlock()
		if !stillArmed {
			t.Fatal("busy no-op unexpectedly consumed urgentCoalesceYield")
		}

		// Idle turn with yield armed MUST service the tail [65..65] BEFORE coalescing the 64 small pages.
		if built, err := refreshMetadataHistoryRoutingContext(ctx, dirAlt, false); err != nil || !built {
			t.Fatalf("yielded idle tail pass: built=%v err=%v", built, err)
		}
		mAltAfter, err := LoadProductionManifest(dirAlt)
		if err != nil {
			t.Fatal(err)
		}
		idxAlt, _ := manifestMetadataRoutingRows(manifestLookupView(mAltAfter))
		if len(idxAlt) != smallCount+1 || mAltAfter.Segments[idxAlt[len(idxAlt)-1]].FromTxNum != uint64(smallCount+1) {
			t.Fatalf("yielded idle turn failed to prioritize tail: shards=%d (want %d)", len(idxAlt), smallCount+1)
		}
		metadataRoutingRefreshCursor.Lock()
		yieldAfter := metadataRoutingRefreshCursor.urgentCoalesceYield
		metadataRoutingRefreshCursor.Unlock()
		if yieldAfter {
			t.Fatal("urgentCoalesceYield must clear after yielding an idle turn to the tail")
		}
	}

	// 5. Bounded coalescer reads on unmergeable pages (Audit M6): even when no
	// output shard is produced, maxInputPages bounds inspected pages cleanly.
	{
		dirUnm := t.TempDir()
		var segsU []SegmentRef
		for tx := uint64(1); tx <= 10; tx++ {
			segsU = append(segsU, writeFastV6TestSegment(t, dirUnm, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("unm-%d", tx)))...)
		}
		if err := PublishManifest(dirUnm, NewManifest(1, 10, segsU)); err != nil {
			t.Fatal(err)
		}
		mU, err := LoadProductionManifest(dirUnm)
		if err != nil {
			t.Fatal(err)
		}
		var pagesU []SegmentRef
		for tx := uint64(1); tx <= 10; tx++ {
			next := tx
			pRef, built, err := buildMetadataHistoryRoutingWithOptions(ctx, dirUnm, mU, 1, tx, &next, smallSystemRoutingWorkLimit{}, 0)
			if err != nil || !built {
				t.Fatalf("build page %d: built=%v err=%v", tx, built, err)
			}
			pagesU = append(pagesU, pRef)
		}
		mU, err = NewAggregator(dirUnm).Integrate(1, 10, pagesU)
		if err != nil {
			t.Fatal(err)
		}
		// Corrupt page 8 (index 7); with maxInputPages=2, coalescer must stop
		// after inspecting 2 pages and NEVER touch page 8.
		metaU, _ := manifestMetadataRoutingRows(manifestLookupView(mU))
		if len(metaU) != 10 {
			t.Fatalf("got %d pages, want 10", len(metaU))
		}
		if err := os.WriteFile(filepath.Join(dirUnm, mU.Segments[metaU[7]].Path), []byte("bad"), 0o600); err != nil {
			t.Fatal(err)
		}
		builtU, okU, errU := coalesceMetadataHistoryRoutingContext(ctx, dirUnm, mU, 8, 2, 0)
		if errU != nil || !okU || len(builtU) != 1 {
			t.Fatalf("bounded coalescer maxInputPages=2 failed: refs=%+v ok=%v err=%v", builtU, okU, errU)
		}
		// Also verify no-output duration/page bound: with maxDuration=1ns on pages 0..9,
		// coalescer aborts cleanly after inspecting 2 pages without touching corrupt page 8.
		_, _, errDur := coalesceMetadataHistoryRoutingContext(ctx, dirUnm, mU, 8, 2048, time.Nanosecond)
		if errDur != nil {
			t.Fatalf("bounded coalescer maxDuration=1ns touched corrupt page 8: %v", errDur)
		}
	}

	// 6. hasPotentialIdleHistoryRouting: no busy-loop on unmergeable >1024-row shards,
	// true on mergeable shards, detects inter-shard gaps (M7) AND adjacent-shard straddles (LOW-4).
	now := time.Now()
	future := now.Add(time.Hour)
	makeFullManifest := func(metaRows uint64, count int) *Manifest {
		var segs []SegmentRef
		maxTo := uint64(count) * 10
		segs = append(segs,
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: maxTo, Path: "history/small.route"},
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: maxTo, Path: "history/acc.route"},
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: maxTo, Path: "history/stor.route"},
			SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAuxiliaryKVHistoryRouting, FromTxNum: 1, ToTxNum: maxTo, Path: "history/aux.route"},
		)
		for i := 0; i < count; i++ {
			from := uint64(i)*10 + 1
			to := from + 9
			segs = append(segs,
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: from, ToTxNum: to, Path: fmt.Sprintf("history/h-%02d.seg", i)},
				SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: from, ToTxNum: to, Rows: metaRows, Path: fmt.Sprintf("history/meta-%02d.route", i)},
			)
		}
		return NewManifest(1, maxTo, segs)
	}

	unmergeable := makeFullManifest(1500, 10) // 1500 + 1500 = 3000 > 2048
	if got := metadataRoutingMergeableSmallPages(unmergeable); got != 0 {
		t.Fatalf("unmergeable 1500-row shards reported %d mergeable pages, want 0", got)
	}
	if hasPotentialIdleHistoryRouting(unmergeable, now, future) {
		t.Fatal("hasPotentialIdleHistoryRouting must return false when no adjacent metadata shards can merge under 2048")
	}

	mergeable := makeFullManifest(1000, 10) // 1000 + 1000 = 2000 <= 2048
	if got := metadataRoutingMergeableSmallPages(mergeable); got != 10 {
		t.Fatalf("mergeable 1000-row shards reported %d mergeable pages, want 10", got)
	}
	if !hasPotentialIdleHistoryRouting(mergeable, now, future) {
		t.Fatal("hasPotentialIdleHistoryRouting must return true when >= 8 mergeable metadata shards exist")
	}

	// Inter-shard metadata gap [11..20] uncovered between [1..10] and [21..30] (Audit M7).
	gapManifest := NewManifest(1, 30, []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 10, Path: "history/h1.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 11, ToTxNum: 20, Path: "history/h2.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 21, ToTxNum: 30, Path: "history/h3.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 30, Path: "history/small.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: 30, Path: "history/acc.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 30, Path: "history/stor.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAuxiliaryKVHistoryRouting, FromTxNum: 1, ToTxNum: 30, Path: "history/aux.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 10, Rows: metadataRoutingMaxShardSources, Path: "history/meta-1.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 21, ToTxNum: 30, Rows: metadataRoutingMaxShardSources, Path: "history/meta-2.route"},
	})
	if !hasPotentialIdleHistoryRouting(gapManifest, now, future) {
		t.Fatal("hasPotentialIdleHistoryRouting must detect inter-shard metadata routing gap [11..20]")
	}

	// Adjacent-shard straddle [8..13] crossing [1..10] and [11..20] with no numerical gap (Audit LOW-4).
	straddleManifest := NewManifest(1, 20, []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 7, Path: "history/h1.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 8, ToTxNum: 13, Path: "history/h2.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 14, ToTxNum: 20, Path: "history/h3.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 20, Path: "history/small.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: 20, Path: "history/acc.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentStorageHistoryRouting, FromTxNum: 1, ToTxNum: 20, Path: "history/stor.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAuxiliaryKVHistoryRouting, FromTxNum: 1, ToTxNum: 20, Path: "history/aux.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 10, Rows: metadataRoutingMaxShardSources, Path: "history/meta-1.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 11, ToTxNum: 20, Rows: metadataRoutingMaxShardSources, Path: "history/meta-2.route"},
	})
	if !hasPotentialIdleHistoryRouting(straddleManifest, now, future) {
		t.Fatal("hasPotentialIdleHistoryRouting must detect adjacent-shard straddle [8..13]")
	}
}
