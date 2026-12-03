package core

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestBlockAppliedLogsDisabledSkipContextEvaluation(t *testing.T) {
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)

	h := gtronlog.LogfmtHandlerWithLevel(io.Discard, gtronlog.LevelInfo)
	gtronlog.SetDefault(gtronlog.NewLogger(h))

	// Disabled calls must return before dereferencing their context arguments.
	traceBlockApplied(nil, nil, 0)
}

func BenchmarkTraceBlockAppliedDisabled(b *testing.B) {
	prev := gtronlog.Root()
	b.Cleanup(func() { gtronlog.SetDefault(prev) })
	h := gtronlog.LogfmtHandlerWithLevel(io.Discard, gtronlog.LevelInfo)
	gtronlog.SetDefault(gtronlog.NewLogger(h))

	b.ReportAllocs()
	for b.Loop() {
		traceBlockApplied(nil, nil, 0)
	}
}

// TestInsertBlock_PhaseTimings verifies that applyBlock emits a Trace-level
// "Block applied" record with the seven phase-timing keys defined in the
// block-sync-logging spec.
func TestInsertBlock_PhaseTimings(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)

	h := gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelTrace)
	gtronlog.SetDefault(gtronlog.NewLogger(h))

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	witnessAddr := testCoreAddr(10)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: testCoreAddr(1), Balance: 100_000_000},
			{Address: witnessAddr, Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1000, URL: "http://w1"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}

	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	block := buildTestBlock(bc, witnessAddr, 3000)
	if err := bc.InsertBlock(block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "Block applied") {
		t.Fatalf("expected 'Block applied' line in log output, got:\n%s", out)
	}
	for _, key := range []string{
		"validate=",
		"execute=",
		"maintenance=",
		"stateCommit=",
		"dpUpdate=",
		"persist=",
		"hooks=",
		"total=",
		"number=1",
	} {
		if !strings.Contains(out, key) {
			t.Errorf("missing key %q in Trace record:\n%s", key, out)
		}
	}
}

func TestCountWitnessSetDelta(t *testing.T) {
	a, b, c := testInsertAddr(1), testInsertAddr(2), testInsertAddr(3)
	if got := countWitnessSetDelta([]tcommon.Address{a, b}, []tcommon.Address{a, b}); got != 0 {
		t.Errorf("identical set delta = %d, want 0", got)
	}
	if got := countWitnessSetDelta([]tcommon.Address{a, b}, []tcommon.Address{a, c}); got != 1 {
		t.Errorf("1-for-1 swap delta = %d, want 1", got)
	}
	if got := countWitnessSetDelta([]tcommon.Address{a, b, c}, []tcommon.Address{a, b}); got != 1 {
		t.Errorf("removal-only delta = %d, want 1", got)
	}
	if got := countWitnessSetDelta([]tcommon.Address{a}, []tcommon.Address{a, b, c}); got != 2 {
		t.Errorf("addition delta = %d, want 2", got)
	}
	if got := countWitnessSetDelta(nil, []tcommon.Address{a, b}); got != 2 {
		t.Errorf("empty prev delta = %d, want 2", got)
	}
	if got := countWitnessSetDelta([]tcommon.Address{a, b}, nil); got != 2 {
		t.Errorf("empty next delta = %d, want 2", got)
	}
}

func TestBlockChain_ReorgLogsInfoAndWarn(t *testing.T) {
	runReorg := func(depth int) string {
		var buf bytes.Buffer
		prev := gtronlog.Root()
		defer gtronlog.SetDefault(prev)
		gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

		diskdb := ethrawdb.NewMemoryDatabase()
		witnessAddr := testInsertAddr(1)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: witnessAddr, Balance: 99_000_000_000_000_000},
			},
			DynamicProperties: map[string]int64{
				"next_maintenance_time": 1<<62 - 1,
			},
		}
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatal(err)
		}
		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
		if err != nil {
			t.Fatal(err)
		}

		parent := bc.CurrentBlock()
		for i := 1; i <= depth; i++ {
			b := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:         int64(i),
						Timestamp:      int64(i) * 3000,
						ParentHash:     parent.Hash().Bytes(),
						WitnessAddress: witnessAddr.Bytes(),
					},
				},
			})
			if err := bc.InsertBlock(b); err != nil {
				t.Fatalf("branch A block %d: %v", i, err)
			}
			parent = b
		}

		parent = bc.genesisBlock
		for i := 1; i <= depth+1; i++ {
			b := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:         int64(i),
						Timestamp:      int64(i)*3000 + 1,
						ParentHash:     parent.Hash().Bytes(),
						WitnessAddress: witnessAddr.Bytes(),
					},
				},
			})
			if err := bc.InsertBlock(b); err != nil {
				t.Fatalf("branch B block %d: %v", i, err)
			}
			parent = b
		}
		return buf.String()
	}

	shallow := runReorg(2)
	if !strings.Contains(shallow, `lvl=info`) || !strings.Contains(shallow, `msg="Chain reorg"`) || !strings.Contains(shallow, "dropped=2") {
		t.Errorf("shallow reorg expected INFO Chain reorg with dropped=2:\n%s", shallow)
	}

	deep := runReorg(4)
	if !strings.Contains(deep, `lvl=warn`) || !strings.Contains(deep, `msg="Chain reorg"`) || !strings.Contains(deep, "dropped=4") {
		t.Errorf("deep reorg expected WARN Chain reorg with dropped=4:\n%s", deep)
	}
}

func TestBlockChain_MaintenanceAndForkActivationLogging(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	diskdb := ethrawdb.NewMemoryDatabase()
	witnessAddr := testInsertAddr(10)
	const interval = int64(21_600_000)
	const baseTS = int64(1_800_000_000_000)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: baseTS,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 99_000_000_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1000, URL: "http://w1"},
		},
		DynamicProperties: map[string]int64{
			"maintenance_time_interval":  interval,
			"next_maintenance_time":      baseTS + interval,
			"remove_the_power_of_the_gr": -1,
			"change_delegation":          1,
			"current_cycle_number":       7,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	// Block 1 (before maintenance boundary), then Block 2 crossing maintenance boundary.
	b1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      baseTS + 3000,
				ParentHash:     bc.CurrentBlock().Hash().Bytes(),
				WitnessAddress: witnessAddr.Bytes(),
			},
		},
	})
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("insert block 1: %v", err)
	}
	b2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				Timestamp:      baseTS + interval + 3000,
				ParentHash:     b1.Hash().Bytes(),
				WitnessAddress: witnessAddr.Bytes(),
			},
		},
	})
	if err := bc.InsertBlock(b2); err != nil {
		t.Fatalf("insert block 2: %v", err)
	}

	out := buf.String()
	// Completed cycle must report pre-increment cycle=7 (not newly started cycle=8).
	for _, want := range []string{`msg="Maintenance cycle completed"`, "module=core/dpos", "number=2", "cycle=7", "witnesses=1", "changed=0"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in maintenance log:\n%s", want, out)
		}
	}

	// Java fork quorum records votes first, then advances VERSION_NUMBER on the following block.
	buf.Reset()
	parent := b2
	for _, num := range []int64{3, 4} {
		b := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      baseTS + interval + num*3000,
					Version:        params.BlockVersion,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnessAddr.Bytes(),
				},
			},
		})
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("insert block %d: %v", num, err)
		}
		parent = b
	}
	out = buf.String()
	for _, want := range []string{`msg="Fork version activated"`, "module=core/forks", "prevVersion=0"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in fork activation log:\n%s", want, out)
		}
	}
}

func TestInsertBlockTimedExcludesChainLockWait(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	witnessAddr := testCoreAddr(10)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1000, URL: "http://w1"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	block := buildTestBlock(bc, witnessAddr, 3000)

	// Hold chainmu to simulate another goroutine executing a slow block while
	// InsertBlockTimed waits on the lock.
	const holdDur = 80 * time.Millisecond
	bc.chainmu.Lock()
	done := make(chan struct{})
	var execElapsed time.Duration
	var totalElapsed time.Duration
	var insertErr error
	go func() {
		defer close(done)
		start := time.Now()
		execElapsed, insertErr = bc.InsertBlockTimed(block)
		totalElapsed = time.Since(start)
	}()
	time.Sleep(holdDur)
	bc.chainmu.Unlock()
	<-done

	if insertErr != nil {
		t.Fatalf("InsertBlockTimed: %v", insertErr)
	}
	if totalElapsed < holdDur/2 {
		t.Fatalf("totalElapsed = %v, expected wait on chainmu (~%v)", totalElapsed, holdDur)
	}
	if execElapsed >= holdDur/2 {
		t.Fatalf("execElapsed = %v included chainmu wait (totalElapsed=%v, holdDur=%v)", execElapsed, totalElapsed, holdDur)
	}
}
