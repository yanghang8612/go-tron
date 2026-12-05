package core

import (
	"bytes"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// TestWave3_PrivateGenesisNextMaintenanceTimeMatchesJava verifies P0-F1:
// for private/custom networks with T0 > 0, next_maintenance_time initializes
// to T0 (java-tron DynamicPropertiesStore constructor parity), so Block #1
// within the first interval triggers maintenance, sets state_flag=1, and
// advances the Block #2 slot window by MaintenanceSkipSlots (9000ms).
func TestWave3_PrivateGenesisNextMaintenanceTimeMatchesJava(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	const (
		t0       int64 = 1_700_000_001_000 // divisible by 3000ms
		interval int64 = 300_000
	)

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: t0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 100_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1000, URL: "http://sr1.local"},
		},
		DynamicProperties: map[string]int64{
			"maintenance_time_interval":    interval,
			"consensus_logic_optimization": 1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(diskdb, sdb, genesis.Config)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()
	engine := dpos.New(bc)
	bc.SetEngine(engine)

	if got := bc.DynProps().NextMaintenanceTime(); got != t0 {
		t.Fatalf("genesis NextMaintenanceTime = %d, want %d (T0)", got, t0)
	}

	pool := txpool.New()

	// Block #1 at T0 + 3000 must trigger maintenance (Block #1 >= T0) and set
	// state_flag=1 with next_maintenance_time = T0 + interval.
	res1, err := BuildBlock(bc, pool, witnessAddr, t0+3000)
	if err != nil {
		t.Fatalf("BuildBlock #1: %v", err)
	}
	b1 := res1.Block
	if err := SignBlock(b1, key); err != nil {
		t.Fatalf("SignBlock #1: %v", err)
	}
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("InsertBlock #1: %v", err)
	}
	if got := bc.DynProps().StateFlag(); got != 1 {
		t.Fatalf("after Block #1 StateFlag = %d, want 1", got)
	}
	if got := bc.DynProps().NextMaintenanceTime(); got != t0+interval {
		t.Fatalf("after Block #1 NextMaintenanceTime = %d, want %d", got, t0+interval)
	}

	// Because StateFlag == 1, Block #2 at T1 + 3000 (without maintenance skip)
	// must be rejected (slot == 0), while T1 + 9000 (skip 2 slots) succeeds.
	badB2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				ParentHash:     b1.Hash().Bytes(),
				Timestamp:      t0 + 6000,
				WitnessAddress: witnessAddr.Bytes(),
				Version:        params.BlockVersion,
			},
		},
	})
	if err := SignBlock(badB2, key); err != nil {
		t.Fatalf("SignBlock bad #2: %v", err)
	}
	if err := bc.InsertBlock(badB2); err == nil {
		t.Fatalf("expected Block #2 at T1+3000 (missing maintenance skip) to fail, got nil")
	}

	res2, err := BuildBlock(bc, pool, witnessAddr, t0+12000)
	if err != nil {
		t.Fatalf("BuildBlock #2: %v", err)
	}
	goodB2 := res2.Block
	if err := SignBlock(goodB2, key); err != nil {
		t.Fatalf("SignBlock #2: %v", err)
	}
	if err := bc.InsertBlock(goodB2); err != nil {
		t.Fatalf("InsertBlock #2 at T1+9000: %v", err)
	}
	if got := bc.DynProps().StateFlag(); got != 0 {
		t.Fatalf("after Block #2 StateFlag = %d, want 0", got)
	}
}

// TestWave3_GenesisCommitteeDerivations verifies P0-F2: committee-configured
// genesis dynamic properties derive total_energy_current_limit,
// total_energy_target_limit, new_reward_algorithm_effective_cycle, and
// memo_fee_history identically to java-tron's DynamicPropertiesStore
// constructor, while respecting explicit overrides.
func TestWave3_GenesisCommitteeDerivations(t *testing.T) {
	t.Run("derives defaults when omitted", func(t *testing.T) {
		diskdb := ethrawdb.NewMemoryDatabase()
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 1_700_000_000_000,
			DynamicProperties: map[string]int64{
				"total_energy_limit": 90_000_000_000,
				"allow_new_reward":   1,
				"memo_fee":           1_000_000,
			},
		}
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		dp := loadGenesisDP(t, diskdb)
		if got := dp.TotalEnergyCurrentLimit(); got != 90_000_000_000 {
			t.Fatalf("TotalEnergyCurrentLimit = %d, want 90000000000", got)
		}
		if got := dp.TotalEnergyTargetLimit(); got != 90_000_000_000/14400 {
			t.Fatalf("TotalEnergyTargetLimit = %d, want %d", got, 90_000_000_000/14400)
		}
		if got := dp.NewRewardAlgorithmEffectiveCycle(); got != 0 {
			t.Fatalf("NewRewardAlgorithmEffectiveCycle = %d, want 0", got)
		}
		if got := dp.MemoFeeHistory(); got != "0:1000000" {
			t.Fatalf("MemoFeeHistory = %q, want %q", got, "0:1000000")
		}
	})

	t.Run("allow_tvm_vote also sets new_reward_algorithm_effective_cycle=0", func(t *testing.T) {
		diskdb := ethrawdb.NewMemoryDatabase()
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			DynamicProperties: map[string]int64{
				"allow_tvm_vote": 1,
			},
		}
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		dp := loadGenesisDP(t, diskdb)
		if got := dp.NewRewardAlgorithmEffectiveCycle(); got != 0 {
			t.Fatalf("NewRewardAlgorithmEffectiveCycle = %d, want 0", got)
		}
	})

	t.Run("explicit overrides are preserved", func(t *testing.T) {
		diskdb := ethrawdb.NewMemoryDatabase()
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 1_700_000_000_000,
			DynamicProperties: map[string]int64{
				"total_energy_limit":                   90_000_000_000,
				"total_energy_current_limit":           80_000_000_000,
				"total_energy_target_limit":            5_000_000,
				"allow_new_reward":                     1,
				"new_reward_algorithm_effective_cycle": 7,
			},
		}
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		dp := loadGenesisDP(t, diskdb)
		if got := dp.TotalEnergyCurrentLimit(); got != 80_000_000_000 {
			t.Fatalf("TotalEnergyCurrentLimit = %d, want 80000000000", got)
		}
		if got := dp.TotalEnergyTargetLimit(); got != 5_000_000 {
			t.Fatalf("TotalEnergyTargetLimit = %d, want 5000000", got)
		}
		if got := dp.NewRewardAlgorithmEffectiveCycle(); got != 7 {
			t.Fatalf("NewRewardAlgorithmEffectiveCycle = %d, want 7", got)
		}
	})
}

// TestWave3_GenesisVariableLengthParentHashBytes verifies that raw non-32B
// genesis parent hashes (e.g. java-tron private config `parentHash = "0x00"`)
// are encoded verbatim into BlockHeaderRaw.ParentHash instead of being padded
// to 32 bytes.
func TestWave3_GenesisVariableLengthParentHashBytes(t *testing.T) {
	shortGen := &params.Genesis{
		Config:          params.MainnetChainConfig,
		Timestamp:       0,
		ParentHashBytes: []byte{0x00},
	}
	zero32Gen := &params.Genesis{
		Config:     params.MainnetChainConfig,
		Timestamp:  0,
		ParentHash: tcommon.Hash{},
	}
	shortBlock, err := GenesisWireBlock(shortGen)
	if err != nil {
		t.Fatalf("GenesisWireBlock(short): %v", err)
	}
	zero32Block, err := GenesisWireBlock(zero32Gen)
	if err != nil {
		t.Fatalf("GenesisWireBlock(zero32): %v", err)
	}
	rawParent := shortBlock.Proto().GetBlockHeader().GetRawData().GetParentHash()
	if !bytes.Equal(rawParent, []byte{0x00}) {
		t.Fatalf("short genesis ParentHash bytes = %x, want 00", rawParent)
	}
	if shortBlock.Hash() == zero32Block.Hash() {
		t.Fatalf("1-byte 0x00 genesis hash should differ from 32-byte zero hash (%s)", shortBlock.Hash())
	}
}
