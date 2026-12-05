package producer

import (
	"testing"

	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
)

// TestWave3_ProducerMinParticipationRateConfigurable verifies P1-12:
// lowering minParticipationRate to 0 allows block production after a cluster
// outage (0% filled slots), while the default 15% blocks production.
func TestWave3_ProducerMinParticipationRateConfigurable(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, pool, engine := setupTestChain(t, witnessAddr)
	defer bc.Close()

	// Seed BLOCK_FILLED_SLOTS with 128 zeros (0% participation).
	seedFilledSlots(t, bc, 0)
	if rate := bc.DynProps().CalculateFilledSlotsCount(); rate != 0 {
		t.Fatalf("expected 0%% participation rate, got %d%%", rate)
	}

	pDefault := New(bc, pool, engine, key)
	pDefault.nowMsFn = func() int64 { return int64(params.BlockProducedInterval) }
	pDefault.tryProduceBlock()
	if bc.CurrentBlock().Number() != 0 {
		t.Fatalf("default 15%% participation threshold should pause production at 0%%; produced block %d", bc.CurrentBlock().Number())
	}

	pZero := New(bc, pool, engine, key)
	pZero.SetMinParticipationRate(0)
	pZero.nowMsFn = func() int64 { return int64(params.BlockProducedInterval) }
	pZero.tryProduceBlock()
	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("minParticipationRate=0 should allow production at 0%%; head=%d", bc.CurrentBlock().Number())
	}
}

func TestWave3_ProducerTuningClamping(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, pool, engine := setupTestChain(t, witnessAddr)
	defer bc.Close()

	p := New(bc, pool, engine, key)
	if got := p.minParticipationRatePct(); got != params.MinParticipationRate {
		t.Fatalf("default minParticipationRatePct = %d, want %d", got, params.MinParticipationRate)
	}
	if got := p.produceTimeoutPct(); got != params.BlockProduceTimeoutPercent {
		t.Fatalf("default produceTimeoutPct = %d, want %d", got, params.BlockProduceTimeoutPercent)
	}

	p.SetMinParticipationRate(-5)
	if got := p.minParticipationRatePct(); got != 0 {
		t.Fatalf("clamped low minParticipationRatePct = %d, want 0", got)
	}
	p.SetMinParticipationRate(150)
	if got := p.minParticipationRatePct(); got != 100 {
		t.Fatalf("clamped high minParticipationRatePct = %d, want 100", got)
	}

	p.SetProduceTimeoutPercent(0)
	if got := p.produceTimeoutPct(); got != 30 {
		t.Fatalf("clamped low produceTimeoutPct = %d, want 30", got)
	}
	p.SetProduceTimeoutPercent(200)
	if got := p.produceTimeoutPct(); got != 100 {
		t.Fatalf("clamped high produceTimeoutPct = %d, want 100", got)
	}
	p.SetProduceTimeoutPercent(75)
	if got := p.produceTimeoutPct(); got != 75 {
		t.Fatalf("produceTimeoutPct = %d, want 75", got)
	}

	// Zero-value Producer literal still falls back to protocol defaults.
	zeroP := &Producer{}
	if got := zeroP.minParticipationRatePct(); got != params.MinParticipationRate {
		t.Fatalf("zero Producer minParticipationRatePct = %d, want %d", got, params.MinParticipationRate)
	}
	if got := zeroP.produceTimeoutPct(); got != params.BlockProduceTimeoutPercent {
		t.Fatalf("zero Producer produceTimeoutPct = %d, want %d", got, params.BlockProduceTimeoutPercent)
	}
}
