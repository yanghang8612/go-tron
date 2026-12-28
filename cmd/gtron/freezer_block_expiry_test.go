package main

import (
	"context"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type fixedSolidEpochSource struct {
	chainfreezer.ChainEpochSource
	solid int64
}

func (s fixedSolidEpochSource) LatestSolidifiedBlockNum() int64 { return s.solid }

// TestGreenfieldEpochBlockExpiryZeroLegacyStageGuardsAndGenesisPreserved
// verifies that greenfield EpochRunner wired via newFreezerChainEpochSource
// performs O(1) rolling block expiry directly without requiring legacy
// StageTxLookup or StageStateHistoryIndex progress, always preserves genesis
// block #0 in hot chaindata, and cleanly reopens after restart.
func TestGreenfieldEpochBlockExpiryZeroLegacyStageGuardsAndGenesisPreserved(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	f, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	cfg := *params.MainnetChainConfig
	cfg.HistoryMode = params.HistoryModeMinimal
	cfg.HistoryEnabled = false
	genesis := &params.Genesis{Config: &cfg, DynamicProperties: map[string]int64{}}
	_, parent, err := core.SetupGenesisBlock(db, genesis)
	if err != nil {
		t.Fatal(err)
	}
	open := func() *core.BlockChain {
		bc, err := core.NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, core.BlockChainConfig{
			Ancient: rawdb.NewFreezerReader(f),
		})
		if err != nil {
			t.Fatalf("open chain with freezer tail %d: %v", f.V2Tail(), err)
		}
		return bc
	}

	bc := open()
	for n := int64(1); n <= 11; n++ {
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     n,
					Timestamp:  3000 * n,
					ParentHash: parent[:],
				},
			},
		})
		if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{block}, nil); err != nil {
			t.Fatal(err)
		}
		parent = block.Hash()
	}
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify ZERO legacy derived stage rows exist before running EpochRunner.
	for _, stage := range []rawdb.StageID{rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if _, present, err := rawdb.ReadStageProgressRow(db, stage); err != nil || present {
			t.Fatalf("unexpected legacy stage %s present=%v err=%v", stage, present, err)
		}
	}

	bc = open()
	epochCfg := chainfreezer.EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   time.Hour,
		TxCompactInterval:          time.Hour,
		MarginBlocks:               1,
		SegmentBlocks:              4,
		FrameBlocks:                2,
		TransactionIndexPrefixBits: 8,
		BlockExpiryWindow:          4, // solid=11 -> expires [1,4) directly in O(1)
		MetricsNamespace:           "test/cmd/greenfield_block_expiry/",
	}
	runner := chainfreezer.NewEpochRunner(
		fixedSolidEpochSource{ChainEpochSource: newFreezerChainEpochSource(bc, f.V2Coverage()), solid: 11},
		f,
		epochCfg,
	)
	runner.NotifyStageFinish(11)
	runner.NotifySolidified(11)

	res, progressed, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !progressed {
		t.Fatalf("FinalizeNextEpochOnce = (%+v, %v, %v), want progressed", res, progressed, err)
	}
	if f.V2Tail() != 4 || f.V2Coverage() != 4 {
		t.Fatalf("after O(1) direct expiry: v2Tail=%d v2Coverage=%d, want 4/4", f.V2Tail(), f.V2Coverage())
	}
	if got := runner.Snapshot().BlockExpiryDirectHotExpired; got != 4 {
		t.Fatalf("BlockExpiryDirectHotExpired = %d, want 4", got)
	}
	// Genesis #0 MUST remain hot in chaindata.
	if raw, ok, err := rawdb.ReadBlockRawStrict(db, 0); err != nil || !ok || len(raw) == 0 {
		t.Fatalf("genesis #0 missing from hot chaindata: ok=%v len=%d err=%v", ok, len(raw), err)
	}
	// Expired blocks 1..3 MUST be O(1)-deleted from hot chaindata.
	for n := uint64(1); n <= 3; n++ {
		if raw, ok, err := rawdb.ReadBlockRawStrict(db, n); err != nil || ok || len(raw) != 0 {
			t.Fatalf("expired block %d still present in hot chaindata: ok=%v len=%d err=%v", n, ok, len(raw), err)
		}
	}
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}
	// Restart must succeed cleanly with expired tail.
	bc = open()
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}
}
