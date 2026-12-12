package core

import (
	"bytes"
	"encoding/binary"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestTronBackend_HeadDPCacheDoesNotPoisonDuringTransition(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)

	// Populate initial cache at stable even generation.
	dp0, err := backend.headDynamicPropertiesStrict()
	if err != nil {
		t.Fatalf("initial headDynamicPropertiesStrict: %v", err)
	}
	if backend.headDPCache.Load() == nil {
		t.Fatal("expected headDPCache to populate at stable generation")
	}
	origFee := dp0.EnergyFee()

	// Simulate an aborted switchFork / mid-CommitBlock transition where
	// headStateSeq is odd and bc.buffer temporarily holds another branch's DP.
	bc.beginHeadStateTransition()
	bc.buffer.BeginBlock(tcommon.Hash{0xaa}, 999)
	rawdb.WriteDynamicProperty(bc.buffer, "ENERGY_FEE", binary.BigEndian.AppendUint64(nil, uint64(origFee+777)))

	// Clear cache and read while transition is in flight: must NOT store the
	// transient DP into headDPCache.
	backend.headDPCache.Store(nil)
	if _, err := backend.headDynamicPropertiesStrict(); err != nil {
		t.Fatalf("in-transition read failed: %v", err)
	}
	if cached := backend.headDPCache.Load(); cached != nil {
		t.Fatalf("headDPCache was poisoned during in-flight transition: %+v", cached)
	}

	// Roll back transient layer (like an aborted switchFork keeping same head
	// block/hash/root) and finish transition.
	bc.buffer.DiscardActive()
	bc.endHeadStateTransition()

	dpAfter, err := backend.headDynamicPropertiesStrict()
	if err != nil {
		t.Fatalf("post-transition headDynamicPropertiesStrict: %v", err)
	}
	if dpAfter.EnergyFee() != origFee {
		t.Fatalf("post-transition EnergyFee = %d, want %d", dpAfter.EnergyFee(), origFee)
	}
	if cached := backend.headDPCache.Load(); cached == nil || cached.stateSeq != bc.HeadStateSeq() {
		t.Fatalf("expected clean cache entry at seq=%d, got %+v", bc.HeadStateSeq(), cached)
	}
}

func TestTronBackend_GetContractInfoRuntimeCodeAndState(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)

	addr := testCoreAddr(42)
	initcode := []byte{0x60, 0x01, 0x60, 0x02}
	runtimeCode := []byte{0x60, 0x80, 0x60, 0x40, 0x52}

	parentHash := bc.CurrentBlock().Hash()
	blockHash := tcommon.Hash{0x42}
	bc.beginHeadStateTransition()
	bc.buffer.BeginBlock(blockHash, 1)
	sdb, err := bc.openCurrentState()
	if err != nil {
		bc.endHeadStateTransition()
		t.Fatalf("openCurrentState: %v", err)
	}
	dp := state.NewDynamicProperties()
	dp.SetCurrentCycleNumber(5)
	if err := dp.FlushRooted(sdb); err != nil {
		bc.endHeadStateTransition()
		t.Fatalf("FlushRooted: %v", err)
	}
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{
		ContractAddress: addr[:],
		Bytecode:        initcode,
		Name:            "RuntimeCheck",
	})
	sdb.SetCode(addr, runtimeCode)
	cs := types.NewContractState(5)
	cs.AddEnergyUsage(12345)
	cs.SetEnergyFactor(3000)
	if err := sdb.WriteContractState(addr, cs); err != nil {
		bc.endHeadStateTransition()
		t.Fatalf("WriteContractState: %v", err)
	}
	if _, _, err := sdb.CommitWithStatsOptions(state.CommitOptions{
		BlockNumber: 1,
		BlockHash:   blockHash,
		ParentHash:  parentHash,
	}); err != nil {
		bc.endHeadStateTransition()
		t.Fatalf("state commit: %v", err)
	}
	bc.buffer.CommitBlock()
	bc.endHeadStateTransition()

	info, err := backend.GetContractInfo(addr)
	if err != nil {
		t.Fatalf("GetContractInfo: %v", err)
	}
	if !bytes.Equal(info.Runtimecode, runtimeCode) {
		t.Fatalf("Runtimecode = %x, want deployed runtime %x (not initcode %x)", info.Runtimecode, runtimeCode, initcode)
	}
	if info.ContractState == nil || info.ContractState.EnergyUsage != 12345 || info.ContractState.EnergyFactor != 3000 || info.ContractState.UpdateCycle != 5 {
		t.Fatalf("unexpected ContractState: %+v", info.ContractState)
	}
}

func TestTronBackend_GetContractInfoDynamicEnergyCatchUpAndDefault(t *testing.T) {
	seedBackend := func(t *testing.T, currentCycle int64, strictMath bool, initial *contractpb.ContractState) (*TronBackend, tcommon.Address) {
		t.Helper()
		bc, cleanup := newTestBlockchain(t)
		t.Cleanup(cleanup)
		addr := testCoreAddr(77)

		commitHeadStateForBackendTest(t, bc, func(sdb *state.StateDB) {
			dp := state.NewDynamicProperties()
			dp.SetCurrentCycleNumber(currentCycle)
			dp.SetDynamicEnergyThreshold(250_000)
			dp.SetDynamicEnergyIncreaseFactor(2000)
			dp.SetDynamicEnergyMaxFactor(34_000)
			dp.SetAllowStrictMath(strictMath)
			if err := dp.FlushRooted(sdb); err != nil {
				t.Fatalf("FlushRooted: %v", err)
			}
			sdb.CreateAccount(addr, corepb.AccountType_Contract)
			sdb.SetContract(addr, &contractpb.SmartContract{
				ContractAddress: addr[:],
				Name:            "DynamicEnergyContract",
			})
			sdb.SetCode(addr, []byte{0x60, 0x00, 0x00})
			if initial != nil {
				if err := sdb.WriteContractState(addr, types.NewContractStateFromPB(initial)); err != nil {
					t.Fatalf("WriteContractState: %v", err)
				}
			}
		})
		return NewTronBackend(bc, nil), addr
	}

	t.Run("MissingStateReturnsDefaultCurrentCycle", func(t *testing.T) {
		backend, addr := seedBackend(t, 13, false, nil)
		info, err := backend.GetContractInfo(addr)
		if err != nil {
			t.Fatalf("GetContractInfo: %v", err)
		}
		if info.ContractState == nil ||
			info.ContractState.UpdateCycle != 13 ||
			info.ContractState.EnergyFactor != 0 ||
			info.ContractState.EnergyUsage != 0 {
			t.Fatalf("missing state = %+v, want {UpdateCycle:13 EnergyFactor:0 EnergyUsage:0}", info.ContractState)
		}
		// Must not mutate persisted chain state.
		sdb, err := backend.chain.openCurrentState()
		if err != nil {
			t.Fatalf("openCurrentState: %v", err)
		}
		if cs, ok, err := sdb.ReadContractStateStrict(addr); err != nil || ok || cs != nil {
			t.Fatalf("GetContractInfo mutated missing state: cs=%+v ok=%v err=%v", cs, ok, err)
		}
	})

	t.Run("SameCycleNoOp", func(t *testing.T) {
		seed := &contractpb.ContractState{UpdateCycle: 13, EnergyUsage: 500_000, EnergyFactor: 4000}
		backend, addr := seedBackend(t, 13, true, seed)
		info, err := backend.GetContractInfo(addr)
		if err != nil {
			t.Fatalf("GetContractInfo: %v", err)
		}
		if info.ContractState == nil ||
			info.ContractState.UpdateCycle != 13 ||
			info.ContractState.EnergyUsage != 500_000 ||
			info.ContractState.EnergyFactor != 4000 {
			t.Fatalf("same-cycle state = %+v, want unchanged %+v", info.ContractState, seed)
		}
	})

	t.Run("PriorCycleIncreaseAndMultiCycleDecayReadOnly", func(t *testing.T) {
		for _, strictMath := range []bool{false, true} {
			for _, tc := range []struct {
				name         string
				currentCycle int64
				seed         *contractpb.ContractState
			}{
				{
					name:         "single_cycle_increase",
					currentCycle: 13,
					seed:         &contractpb.ContractState{UpdateCycle: 12, EnergyUsage: 500_000, EnergyFactor: 4000},
				},
				{
					name:         "increase_then_multi_cycle_decay",
					currentCycle: 20,
					seed:         &contractpb.ContractState{UpdateCycle: 12, EnergyUsage: 500_000, EnergyFactor: 8000},
				},
				{
					name:         "pure_multi_cycle_decay",
					currentCycle: 18,
					seed:         &contractpb.ContractState{UpdateCycle: 12, EnergyUsage: 100_000, EnergyFactor: 8000},
				},
			} {
				backend, addr := seedBackend(t, tc.currentCycle, strictMath, &contractpb.ContractState{
					UpdateCycle:  tc.seed.UpdateCycle,
					EnergyUsage:  tc.seed.EnergyUsage,
					EnergyFactor: tc.seed.EnergyFactor,
				})
				want := types.NewContractStateFromPB(&contractpb.ContractState{
					UpdateCycle:  tc.seed.UpdateCycle,
					EnergyUsage:  tc.seed.EnergyUsage,
					EnergyFactor: tc.seed.EnergyFactor,
				})
				want.CatchUpToCycle(tc.currentCycle, 250_000, 2000, 34_000, strictMath)

				info, err := backend.GetContractInfo(addr)
				if err != nil {
					t.Fatalf("%s strict=%v GetContractInfo: %v", tc.name, strictMath, err)
				}
				if info.ContractState == nil ||
					info.ContractState.UpdateCycle != want.UpdateCycle() ||
					info.ContractState.EnergyFactor != want.EnergyFactor() ||
					info.ContractState.EnergyUsage != want.EnergyUsage() {
					t.Fatalf("%s strict=%v got=%+v want=%+v", tc.name, strictMath, info.ContractState, want.Proto())
				}

				// Persisted ContractState must remain untouched (read-only catch-up).
				sdb, err := backend.chain.openCurrentState()
				if err != nil {
					t.Fatalf("openCurrentState: %v", err)
				}
				stored, ok, err := sdb.ReadContractStateStrict(addr)
				if err != nil || !ok || stored == nil {
					t.Fatalf("ReadContractStateStrict: stored=%v ok=%v err=%v", stored, ok, err)
				}
				if stored.UpdateCycle() != tc.seed.UpdateCycle ||
					stored.EnergyUsage() != tc.seed.EnergyUsage ||
					stored.EnergyFactor() != tc.seed.EnergyFactor {
					t.Fatalf("%s strict=%v GetContractInfo mutated stored state: got=%+v want=%+v", tc.name, strictMath, stored.Proto(), tc.seed)
				}
			}
		}
	})
}

func TestTronBackend_BuildContractTransactionNilHeadAndCurrentBlockHash(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)

	h, ok := backend.CurrentBlockHash()
	if !ok || h != bc.CurrentBlock().Hash() {
		t.Fatalf("CurrentBlockHash = (%x, %v), want (%x, true)", h, ok, bc.CurrentBlock().Hash())
	}
	if n := backend.TotalSignNum(); n != 5 {
		t.Fatalf("TotalSignNum = %d, want 5", n)
	}

	// Nil currentBlock must return an error instead of panicking.
	bc.currentBlock.Store(nil)
	if _, ok := backend.CurrentBlockHash(); ok {
		t.Fatal("expected CurrentBlockHash ok=false when currentBlock is nil")
	}
	if _, err := backend.BuildContractTransaction(
		corepb.Transaction_Contract_TransferContract,
		&contractpb.TransferContract{},
		0,
	); err == nil {
		t.Fatal("expected error from BuildContractTransaction with nil currentBlock")
	}
}

func TestHeadStateTransitionNestingKeepsSeqOdd(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)

	startSeq := bc.HeadStateSeq()
	if startSeq%2 != 0 {
		t.Fatalf("initial HeadStateSeq = %d, want even", startSeq)
	}

	// Outer transition enters odd state.
	bc.beginHeadStateTransition()
	oddSeq := bc.HeadStateSeq()
	if oddSeq != startSeq+1 || oddSeq%2 != 1 {
		t.Fatalf("after outer begin: seq = %d, want odd %d", oddSeq, startSeq+1)
	}

	// Nested transitions (e.g. switchFork -> replayForkLCALocked -> applyBlockWithPlan,
	// or RestartSyncFromHeight -> insertBlocksLocked) must NOT flip parity back to even.
	bc.beginHeadStateTransition()
	if got := bc.HeadStateSeq(); got != oddSeq {
		t.Fatalf("after nested begin (depth 2): seq = %d, want unchanged odd %d", got, oddSeq)
	}
	bc.beginHeadStateTransition()
	if got := bc.HeadStateSeq(); got != oddSeq {
		t.Fatalf("after nested begin (depth 3): seq = %d, want unchanged odd %d", got, oddSeq)
	}

	// Ending inner transitions must keep HeadStateSeq odd and prevent headDPCache population.
	bc.endHeadStateTransition()
	if got := bc.HeadStateSeq(); got != oddSeq {
		t.Fatalf("after inner end (depth 2): seq = %d, want unchanged odd %d", got, oddSeq)
	}
	backend.headDPCache.Store(nil)
	if _, err := backend.headDynamicPropertiesStrict(); err != nil {
		t.Fatalf("headDynamicPropertiesStrict during nested transition: %v", err)
	}
	if cached := backend.headDPCache.Load(); cached != nil {
		t.Fatalf("headDPCache populated during active nested transition: %+v", cached)
	}

	bc.endHeadStateTransition()
	if got := bc.HeadStateSeq(); got != oddSeq {
		t.Fatalf("after inner end (depth 1): seq = %d, want unchanged odd %d", got, oddSeq)
	}

	// Outermost end finally returns HeadStateSeq to even.
	bc.endHeadStateTransition()
	endSeq := bc.HeadStateSeq()
	if endSeq != oddSeq+1 || endSeq%2 != 0 {
		t.Fatalf("after outer end (depth 0): seq = %d, want even %d", endSeq, oddSeq+1)
	}

	// Unmatched extra end must be a safe no-op and never underflow or toggle parity.
	bc.endHeadStateTransition()
	if got := bc.HeadStateSeq(); got != endSeq {
		t.Fatalf("after extra unmatched end: seq = %d, want unchanged even %d", got, endSeq)
	}

	// Subsequent transition advances cleanly to next odd/even pair.
	bc.beginHeadStateTransition()
	if got := bc.HeadStateSeq(); got != endSeq+1 {
		t.Fatalf("next begin: seq = %d, want %d", got, endSeq+1)
	}
	bc.endHeadStateTransition()
	if got := bc.HeadStateSeq(); got != endSeq+2 {
		t.Fatalf("next end: seq = %d, want %d", got, endSeq+2)
	}
}
