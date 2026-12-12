package main

import (
	"fmt"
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

type fixedSolidFreezerChainSource struct {
	chainfreezer.ChainSource
	solid int64
}

func (s fixedSolidFreezerChainSource) LatestSolidifiedBlockNum() int64 { return s.solid }

func setSolidifiedForExpiryTest(bc *core.BlockChain, solid int64) {
	dynProps := bc.DynProps()
	dynProps.SetLatestSolidifiedBlockNum(solid)
	bc.SetDynPropsCacheForTest(dynProps)
}

func TestBlockExpiryCappedByTxLookupAndRestart(t *testing.T) {
	cases := []struct {
		initialTxLookup uint64
		wantTailPass1   uint64
		wantDirectPass1 uint64
	}{
		{initialTxLookup: 0, wantTailPass1: 0, wantDirectPass1: 0},
		{initialTxLookup: 2, wantTailPass1: 0, wantDirectPass1: 0},
		{initialTxLookup: 4, wantTailPass1: 4, wantDirectPass1: 4},
		{initialTxLookup: 8, wantTailPass1: 4, wantDirectPass1: 4},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("txLookup=%d", tc.initialTxLookup), func(t *testing.T) {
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
			cfg.HistoryEnabled = false
			genesis := &params.Genesis{Config: &cfg, DynamicProperties: map[string]int64{}}
			_, parent, err := core.SetupGenesisBlock(db, genesis)
			if err != nil {
				t.Fatal(err)
			}
			open := func() *core.BlockChain {
				bc, err := core.NewBlockChainWithAncient(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, rawdb.NewFreezerReader(f))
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

			bc = open()
			if tc.initialTxLookup > 0 {
				res, err := bc.AdvanceTransactionLookupStage(tc.initialTxLookup)
				if err != nil || !res.Advanced {
					t.Fatalf("initial AdvanceTransactionLookupStage(%d) = %+v, err=%v", tc.initialTxLookup, res, err)
				}
			}

			runnerCfg := chainfreezer.Config{
				Enabled:                             true,
				MarginBlocks:                        1,
				BatchBlocks:                         16,
				V2Enabled:                           true,
				DirectV2:                            true,
				V2SegmentBlocks:                     4,
				V2FrameBlocks:                       2,
				BlockExpiryWindow:                   4, // solid=11 -> base expire target 7
				DisableStateHistoryIndexExpiryGuard: disableStateHistoryIndexExpiryGuard(&cfg),
				Interval:                            time.Hour,
				MetricsNamespace:                    fmt.Sprintf("test/cmd/block_expiry_txlookup_%d/", tc.initialTxLookup),
			}
			runner := chainfreezer.New(fixedSolidFreezerChainSource{ChainSource: newFreezerChainSource(bc), solid: 11}, newFreezerStore(f), runnerCfg)
			if _, err := runner.OnePass(); err != nil {
				t.Fatalf("pass 1 OnePass: %v", err)
			}
			if f.V2Tail() != tc.wantTailPass1 || f.V2Coverage() != 4 {
				t.Fatalf("after pass 1: v2Tail=%d v2Coverage=%d, want %d/4", f.V2Tail(), f.V2Coverage(), tc.wantTailPass1)
			}
			if got := runner.Snapshot().BlockExpiryDirectHotExpired; got != tc.wantDirectPass1 {
				t.Fatalf("BlockExpiryDirectHotExpired = %d, want %d", got, tc.wantDirectPass1)
			}

			// Incremental TxLookup advance after expiry pass must succeed.
			if _, err := bc.AdvanceTransactionLookupStage(2); err != nil {
				t.Fatalf("AdvanceTransactionLookupStage(2) after pass 1: %v", err)
			}
			// Restart via NewBlockChainWithAncient must succeed before full catch-up.
			if err := bc.Close(); err != nil {
				t.Fatal(err)
			}
			bc = open()

			// Catch StageTxLookup all the way up to Finish (11), then verify expiry
			// proceeds normally for previously-retained segment [0, 4).
			if _, err := bc.AdvanceTransactionLookupStage(16); err != nil {
				t.Fatalf("AdvanceTransactionLookupStage catch-up: %v", err)
			}
			runner = chainfreezer.New(fixedSolidFreezerChainSource{ChainSource: newFreezerChainSource(bc), solid: 11}, newFreezerStore(f), runnerCfg)
			if _, err := runner.OnePass(); err != nil {
				t.Fatalf("post-catch-up OnePass: %v", err)
			}
			if f.V2Tail() != 4 {
				t.Fatalf("after TxLookup catch-up: v2Tail=%d, want 4", f.V2Tail())
			}
			if err := bc.Close(); err != nil {
				t.Fatal(err)
			}
			bc = open()
			if err := bc.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBlockExpiryCappedByStateHistoryIndexAndRestart(t *testing.T) {
	for _, initialHistIdx := range []uint64{0, 2} {
		t.Run(fmt.Sprintf("historyEnabled_histIdx=%d", initialHistIdx), func(t *testing.T) {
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
			cfg.HistoryEnabled = true
			genesis := &params.Genesis{Config: &cfg, DynamicProperties: map[string]int64{}}
			_, parent, err := core.SetupGenesisBlock(db, genesis)
			if err != nil {
				t.Fatal(err)
			}
			open := func(chainCfg *params.ChainConfig) *core.BlockChain {
				bc, err := core.NewBlockChainWithAncient(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), chainCfg, rawdb.NewFreezerReader(f))
				if err != nil {
					t.Fatalf("open chain (HistoryEnabled=%v, v2Tail=%d): %v", chainCfg.HistoryEnabled, f.V2Tail(), err)
				}
				return bc
			}

			bc := open(&cfg)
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

			bc = open(&cfg)
			setSolidifiedForExpiryTest(bc, 11)
			// Catch StageTxLookup all the way up so only StageStateHistoryIndex lags.
			if _, err := bc.AdvanceTransactionLookupStage(16); err != nil {
				t.Fatalf("catch up TxLookup: %v", err)
			}
			if initialHistIdx > 0 {
				if res, err := bc.AdvanceStateHistoryIndexStage(initialHistIdx); err != nil || !res.Advanced {
					t.Fatalf("initial AdvanceStateHistoryIndexStage(%d) = %+v, err=%v", initialHistIdx, res, err)
				}
			}

			runnerCfg := chainfreezer.Config{
				Enabled:                             true,
				MarginBlocks:                        1,
				BatchBlocks:                         16,
				V2Enabled:                           true,
				DirectV2:                            true,
				V2SegmentBlocks:                     4,
				V2FrameBlocks:                       2,
				BlockExpiryWindow:                   4, // solid=11 -> base target 7
				DisableStateHistoryIndexExpiryGuard: disableStateHistoryIndexExpiryGuard(&cfg),
				Interval:                            time.Hour,
				MetricsNamespace:                    fmt.Sprintf("test/cmd/block_expiry_histidx_%d/", initialHistIdx),
			}
			if runnerCfg.DisableStateHistoryIndexExpiryGuard {
				t.Fatal("expected DisableStateHistoryIndexExpiryGuard=false when HistoryEnabled=true")
			}

			runner := chainfreezer.New(fixedSolidFreezerChainSource{ChainSource: newFreezerChainSource(bc), solid: 11}, newFreezerStore(f), runnerCfg)
			if _, err := runner.OnePass(); err != nil {
				t.Fatalf("pass 1 OnePass: %v", err)
			}
			if f.V2Tail() != 0 || f.V2Coverage() != 4 {
				t.Fatalf("expected expiry capped by StageStateHistoryIndex=%d: v2Tail=%d v2Coverage=%d, want 0/4",
					initialHistIdx, f.V2Tail(), f.V2Coverage())
			}

			// Restart and advance StageStateHistoryIndex past segment boundary 4.
			if err := bc.Close(); err != nil {
				t.Fatal(err)
			}
			bc = open(&cfg)
			setSolidifiedForExpiryTest(bc, 11)
			if _, err := bc.AdvanceStateHistoryIndexStage(16); err != nil {
				t.Fatalf("AdvanceStateHistoryIndexStage catch-up: %v", err)
			}
			runner = chainfreezer.New(fixedSolidFreezerChainSource{ChainSource: newFreezerChainSource(bc), solid: 11}, newFreezerStore(f), runnerCfg)
			if _, err := runner.OnePass(); err != nil {
				t.Fatalf("pass 2 OnePass after StageStateHistoryIndex catch-up: %v", err)
			}
			if f.V2Tail() != 4 {
				t.Fatalf("after StageStateHistoryIndex catch-up: v2Tail=%d, want 4", f.V2Tail())
			}
			if err := bc.Close(); err != nil {
				t.Fatal(err)
			}
			bc = open(&cfg)
			if err := bc.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}

	// Verify operator switching to --history.enabled=false on a datadir with a
	// frozen StageStateHistoryIndex row sets DisableStateHistoryIndexExpiryGuard=true
	// and does not wedge rolling block expiry.
	t.Run("historyDisabled_bypasses_frozen_histIdx", func(t *testing.T) {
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

		enabledCfg := *params.MainnetChainConfig
		enabledCfg.HistoryEnabled = true
		genesis := &params.Genesis{Config: &enabledCfg, DynamicProperties: map[string]int64{}}
		_, parent, err := core.SetupGenesisBlock(db, genesis)
		if err != nil {
			t.Fatal(err)
		}
		bc, err := core.NewBlockChainWithAncient(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &enabledCfg, rawdb.NewFreezerReader(f))
		if err != nil {
			t.Fatal(err)
		}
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
		bc, err = core.NewBlockChainWithAncient(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &enabledCfg, rawdb.NewFreezerReader(f))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bc.AdvanceTransactionLookupStage(16); err != nil {
			t.Fatal(err)
		}
		setSolidifiedForExpiryTest(bc, 11)
		if res, err := bc.AdvanceStateHistoryIndexStage(2); err != nil || !res.Advanced {
			t.Fatalf("seed frozen StageStateHistoryIndex=2: %+v %v", res, err)
		}
		if err := bc.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen with --history.enabled=false.
		disabledCfg := *params.MainnetChainConfig
		disabledCfg.HistoryEnabled = false
		bc, err = core.NewBlockChainWithAncient(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &disabledCfg, rawdb.NewFreezerReader(f))
		if err != nil {
			t.Fatalf("reopen with HistoryEnabled=false: %v", err)
		}
		runnerCfg := chainfreezer.Config{
			Enabled:                             true,
			MarginBlocks:                        1,
			BatchBlocks:                         16,
			V2Enabled:                           true,
			DirectV2:                            true,
			V2SegmentBlocks:                     4,
			V2FrameBlocks:                       2,
			BlockExpiryWindow:                   4,
			DisableStateHistoryIndexExpiryGuard: disableStateHistoryIndexExpiryGuard(&disabledCfg),
			Interval:                            time.Hour,
			MetricsNamespace:                    "test/cmd/block_expiry_histidx_disabled/",
		}
		if !runnerCfg.DisableStateHistoryIndexExpiryGuard {
			t.Fatal("expected DisableStateHistoryIndexExpiryGuard=true when HistoryEnabled=false")
		}
		runner := chainfreezer.New(fixedSolidFreezerChainSource{ChainSource: newFreezerChainSource(bc), solid: 11}, newFreezerStore(f), runnerCfg)
		if _, err := runner.OnePass(); err != nil {
			t.Fatalf("OnePass with HistoryEnabled=false: %v", err)
		}
		if f.V2Tail() != 4 {
			t.Fatalf("expected direct hot expiry to proceed when HistoryEnabled=false: v2Tail=%d, want 4", f.V2Tail())
		}
		if err := bc.Close(); err != nil {
			t.Fatal(err)
		}
		// Reopen again after block 2 (where frozen StageStateHistoryIndex points) has expired.
		bc, err = core.NewBlockChainWithAncient(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &disabledCfg, rawdb.NewFreezerReader(f))
		if err != nil {
			t.Fatalf("reopen after expiry with HistoryEnabled=false: %v", err)
		}
		if err := bc.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
