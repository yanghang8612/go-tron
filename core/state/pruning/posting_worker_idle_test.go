package pruning

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestPostingPruneWorkerIdleModeBypassesGateAndUsesIdleLimitsAndDuty(t *testing.T) {
	var syncing atomic.Bool
	var sawIdleCtx bool
	var sawLimits rawdb.StateChangePostingPruneLimits
	var calls int

	gate := maintenance.NewHeavyWorkGate()
	releaseGate, ok := gate.TryAcquire()
	if !ok {
		t.Fatal("failed to hold heavy work gate")
	}
	defer releaseGate()

	cfg := postingWorkerTestConfig(t,
		func() PostingPruneBoundary {
			return PostingPruneBoundary{PrunedThrough: 1000, ProofHead: 1000, ProofHash: common.Hash{1}}
		},
		func(ctx context.Context, _ PostingPruneBoundary, _ common.Hash, _ []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			calls++
			sawIdleCtx = PostingPruneIdleContext(ctx)
			sawLimits = limits
			return PostingPruneChunkOutcome{
				Result: rawdb.StateChangePostingPruneChunkResult{
					RowsScanned:  100,
					BytesScanned: 4 << 20,
					RowsDeleted:  100,
					BytesDeleted: 4 << 20,
					NextCursor:   []byte{0x01},
				},
				Timings: PostingPruneTimings{ChainHeld: 20 * time.Millisecond},
			}, nil
		},
	)
	cfg.HeavyWorkGate = gate
	cfg.SyncActive = syncing.Load
	cfg.IdleLimits = rawdb.StateChangePostingPruneLimits{
		MaxScannedRows:  65536,
		MaxScannedBytes: 16 << 20,
		MaxDeleteBytes:  4 << 20,
		MaxDuration:     25 * time.Millisecond,
	}

	w := NewPostingPruneWorker(cfg)

	// 1. Idle (!syncing): bypasses held HeavyWorkGate, passes IdleLimits + idle context, uses 20% duty (20ms * 4 = 80ms).
	syncing.Store(false)
	if err := w.runChunk(context.Background()); err != nil {
		t.Fatalf("idle runChunk: %v", err)
	}
	if calls != 1 || !sawIdleCtx {
		t.Fatalf("expected idle chunk execution: calls=%d sawIdleCtx=%v", calls, sawIdleCtx)
	}
	if sawLimits.MaxDeleteBytes != 4<<20 || sawLimits.MaxDuration != 25*time.Millisecond {
		t.Fatalf("expected IdleLimits, got %+v", sawLimits)
	}
	if w.nextDelay != 80*time.Millisecond {
		t.Fatalf("idle recovery = %v, want 80ms (4x 20ms)", w.nextDelay)
	}

	// 2. Syncing (syncing == true): respects held HeavyWorkGate and defers immediately.
	syncing.Store(true)
	if err := w.runChunk(context.Background()); err != nil {
		t.Fatalf("syncing runChunk: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected gate deferral while syncing, got calls=%d", calls)
	}
	if w.counts["deferred/gate"] != 1 {
		t.Fatalf("deferred/gate = %d, want 1", w.counts["deferred/gate"])
	}
}

func TestPostingPruneRecoveryForMode(t *testing.T) {
	if got := postingPruneRecoveryForMode(time.Second, 20*time.Millisecond, true, false, false); got != 980*time.Millisecond {
		t.Fatalf("syncing 2%% duty = %v, want 980ms", got)
	}
	if got := postingPruneRecoveryForMode(time.Second, 20*time.Millisecond, true, true, false); got != 80*time.Millisecond {
		t.Fatalf("idle 20%% duty = %v, want 80ms", got)
	}
	if got := postingPruneRecoveryForMode(time.Second, 5*time.Millisecond, true, true, false); got != 50*time.Millisecond {
		t.Fatalf("idle floor = %v, want 50ms", got)
	}
	if got := postingPruneRecoveryForMode(time.Second, 20*time.Millisecond, true, true, true); got != 180*time.Millisecond {
		t.Fatalf("idle debtRelief 10%% duty = %v, want 180ms", got)
	}
	if got := postingPruneRecoveryForMode(time.Second, 5*time.Millisecond, true, true, true); got != 100*time.Millisecond {
		t.Fatalf("idle debtRelief floor = %v, want 100ms", got)
	}
}
