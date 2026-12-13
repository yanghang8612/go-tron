package vm

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
)

func newTestTVMWithDB(t testing.TB) (*TVM, *state.StateDB, *state.DynamicProperties) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	stateDB, err := state.New(tcommon.Hash(ethtypes.EmptyRootHash), sdb)
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	stateDB.SetDynamicProperties(dp)

	tvm := NewTVM(stateDB, dp, tcommon.Address{}, 1, 1000, tcommon.Address{}, 1, TVMConfig{DynamicEnergy: true})
	tvm.SetDB(diskdb)
	return tvm, stateDB, dp
}

func TestUpdateContractEnergyFactor_BootstrapsFresh(t *testing.T) {
	tvm, stateDB, dp := newTestTVMWithDB(t)
	dp.SetCurrentCycleNumber(42)
	addr := tcommon.Address{0x41, 0x01}

	got := updateContractEnergyFactor(tvm, addr)

	// Fresh contract → factor is exactly 1.0× (= decimal).
	if got != types.DynamicEnergyFactorDecimal {
		t.Fatalf("factor: got %d, want %d", got, types.DynamicEnergyFactorDecimal)
	}
	// State persisted at cycle 42 with zero factor/usage.
	cs := stateDB.ReadContractState(addr)
	if cs == nil {
		t.Fatal("state should have been written")
	}
	if cs.UpdateCycle() != 42 || cs.EnergyFactor() != 0 {
		t.Fatalf("state: cycle=%d factor=%d", cs.UpdateCycle(), cs.EnergyFactor())
	}
}

func TestUpdateContractEnergyFactor_AdvancesAcrossCycles(t *testing.T) {
	tvm, stateDB, dp := newTestTVMWithDB(t)
	dp.SetCurrentCycleNumber(1001)
	dp.Set("dynamic_energy_threshold", 900_000)
	dp.SetDynamicEnergyIncreaseFactor(2000)
	dp.SetDynamicEnergyMaxFactor(10000)

	addr := tcommon.Address{0x41, 0x02}
	// Seed prior state: cycle 1000, factor 5000, usage 1M.
	prior := types.NewContractState(1000)
	prior.SetEnergyFactor(5000)
	prior.AddEnergyUsage(1_000_000)
	_ = stateDB.WriteContractState(addr, prior)

	got := updateContractEnergyFactor(tvm, addr)

	// Expected: catchUp bumps factor to 8000, returned multiplier = 18000.
	if got != 18_000 {
		t.Fatalf("factor: got %d, want 18000", got)
	}
	updated := stateDB.ReadContractState(addr)
	if updated.EnergyFactor() != 8000 {
		t.Fatalf("stored factor: got %d, want 8000", updated.EnergyFactor())
	}
	if updated.UpdateCycle() != 1001 {
		t.Fatalf("cycle: got %d, want 1001", updated.UpdateCycle())
	}
}

func TestApplyDynamicEnergyPenalty(t *testing.T) {
	decimal := types.DynamicEnergyFactorDecimal
	// Factor at 1.0× → no penalty.
	if p := applyDynamicEnergyPenalty(100, decimal); p != 0 {
		t.Fatalf("no-penalty: got %d", p)
	}
	// Factor 1.5×: 100 × 1.5 = 150, penalty = 50.
	if p := applyDynamicEnergyPenalty(100, decimal*3/2); p != 50 {
		t.Fatalf("1.5x: got %d, want 50", p)
	}
	// Factor 2.0×: 100 → 200, penalty 100.
	if p := applyDynamicEnergyPenalty(100, 2*decimal); p != 100 {
		t.Fatalf("2x: got %d, want 100", p)
	}
	// Zero-cost opcode → zero penalty.
	if p := applyDynamicEnergyPenalty(0, 10*decimal); p != 0 {
		t.Fatalf("zero-cost: got %d", p)
	}
}

func TestRecordContractEnergyUsage_Accumulates(t *testing.T) {
	tvm, stateDB, dp := newTestTVMWithDB(t)
	dp.SetCurrentCycleNumber(7)
	addr := tcommon.Address{0x41, 0x03}

	recordContractEnergyUsage(tvm, addr, 500)
	recordContractEnergyUsage(tvm, addr, 300)

	cs := stateDB.ReadContractState(addr)
	if cs == nil {
		t.Fatal("state not written")
	}
	if cs.EnergyUsage() != 800 {
		t.Fatalf("usage: got %d, want 800", cs.EnergyUsage())
	}
	if cs.UpdateCycle() != 7 {
		t.Fatalf("cycle on bootstrap: got %d, want 7", cs.UpdateCycle())
	}
}

func TestInterpreter_DynamicEnergyPenaltyCharged(t *testing.T) {
	tvm, stateDB, dp := newTestTVMWithDB(t)
	dp.SetCurrentCycleNumber(10)
	dp.Set("dynamic_energy_threshold", 0)
	dp.SetDynamicEnergyIncreaseFactor(2000)
	dp.SetDynamicEnergyMaxFactor(10000)

	// Seed contract state with a factor > 0 so penalty applies.
	addr := tcommon.Address{0x41, 0x04}
	cs := types.NewContractState(10)
	cs.SetEnergyFactor(5000) // 1.5× multiplier
	_ = stateDB.WriteContractState(addr, cs)

	// ADD (0x01) has energyCost = 3. With factor 1.5× the charge is 4
	// (3 base + 1 penalty after truncation): 3 × 15000 / 10000 = 4.
	code := []byte{
		0x60, 0x01, // PUSH1 1
		0x60, 0x02, // PUSH1 2
		0x01, // ADD
		0x00, // STOP
	}
	contract := NewContract(tcommon.Address{0x41, 0x00}, addr, 0, 100)
	contract.SetCode(addr, code)

	_, err := tvm.interpreter.Run(contract)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	// PUSH1 (3 each) × 2 + ADD (3) = 9 base. With factor 1.5× → 12.
	// But PUSH1 is base 3, penalty = 3*15000/10000 − 3 = 4 − 3 = 1.
	// ADD: same. Total opcodes: 3 ops × 4 = 12 charged.
	used := 100 - contract.Energy
	if used != 12 {
		t.Fatalf("energy charged: got %d, want 12 (9 base + 3 penalty)", used)
	}
	if got := tvm.EnergyPenaltyTotal; got != 3 {
		t.Fatalf("energy penalty total: got %d, want 3", got)
	}

	// ContractState.EnergyUsage should accumulate only the base 9.
	updated := stateDB.ReadContractState(addr)
	if updated.EnergyUsage() != 9 {
		t.Fatalf("recorded usage: got %d, want 9", updated.EnergyUsage())
	}
	if got := tvm.RawEnergyUsage(); got != 9 {
		t.Fatalf("raw execution energy: got %d, want 9", got)
	}
}

func TestInterpreter_DynamicEnergyNestedCallsRecordParentAndChildSeparately(t *testing.T) {
	tvm, stateDB, _ := newTestTVMWithDB(t)
	parent := tcommon.Address{0x41, 0x31}
	child := tcommon.Address{0x41, 0x32}

	childCode := []byte{
		byte(PUSH1), 0x01,
		byte(PUSH1), 0x02,
		byte(ADD),
		byte(STOP),
	}
	tvm.StateDB.SetCode(child, childCode)

	parentCode := []byte{
		byte(PUSH1), 0x00, // retSize
		byte(PUSH1), 0x00, // retOffset
		byte(PUSH1), 0x00, // inSize
		byte(PUSH1), 0x00, // inOffset
		byte(PUSH1), 0x00, // value
		byte(PUSH20),
	}
	parentCode = append(parentCode, child[1:]...)
	parentCode = append(parentCode,
		byte(PUSH2), 0x27, 0x10, // gas
		byte(CALL),
		byte(STOP),
	)

	contract := NewContract(tcommon.Address{0x41, 0x00}, parent, 0, 100_000)
	contract.SetCode(parent, parentCode)
	if _, err := tvm.interpreter.Run(contract); err != nil {
		t.Fatalf("run: %v", err)
	}

	if got := stateDB.ReadContractState(parent).EnergyUsage(); got != 61 {
		t.Fatalf("parent usage: got %d, want 61", got)
	}
	if got := stateDB.ReadContractState(child).EnergyUsage(); got != 9 {
		t.Fatalf("child usage: got %d, want 9", got)
	}
	if got := tvm.RawEnergyUsage(); got != 70 {
		t.Fatalf("raw execution energy: got %d, want parent+child 70", got)
	}
}

func TestInterpreter_DynamicEnergyOffNoPenalty(t *testing.T) {
	tvm, stateDB, dp := newTestTVMWithDB(t)
	tvm.cfg.DynamicEnergy = false
	tvm.interpreter.tvmConfig.DynamicEnergy = false
	dp.SetCurrentCycleNumber(10)

	addr := tcommon.Address{0x41, 0x05}
	// Seed a factor, but since flag is off the interpreter must ignore it.
	cs := types.NewContractState(10)
	cs.SetEnergyFactor(10000) // would be 2.0× if applied
	_ = stateDB.WriteContractState(addr, cs)

	code := []byte{0x60, 0x01, 0x60, 0x02, 0x01, 0x00}
	contract := NewContract(tcommon.Address{0x41, 0x00}, addr, 0, 100)
	contract.SetCode(addr, code)

	if _, err := tvm.interpreter.Run(contract); err != nil {
		t.Fatal(err)
	}
	// Exactly 9 energy spent (base, no penalty, no usage recorded).
	if used := 100 - contract.Energy; used != 9 {
		t.Fatalf("energy: got %d, want 9", used)
	}
}

func TestRawEnergyUsageExcludesRejectedOutOfEnergyCharge(t *testing.T) {
	t.Run("fixed cost", func(t *testing.T) {
		addr := tcommon.Address{0x41, 0x61}
		tvm, _ := newTestTVMWithFactor(t, addr, 5000)
		contract := NewContract(tcommon.Address{0x41}, addr, 0, 2)
		contract.SetCode(addr, []byte{byte(PUSH1), 0x01})

		if _, err := tvm.interpreter.Run(contract); !errors.Is(err, ErrOutOfEnergy) {
			t.Fatalf("run error = %v, want out of energy", err)
		}
		if got := tvm.RawEnergyUsage(); got != 0 {
			t.Fatalf("raw execution energy = %d, want 0 for rejected first opcode", got)
		}
	})

	t.Run("dynamic cost after charged opcodes", func(t *testing.T) {
		addr := tcommon.Address{0x41, 0x62}
		tvm, _ := newTestTVMWithFactor(t, addr, 5000)
		contract := NewContract(tcommon.Address{0x41}, addr, 0, 10)
		contract.SetCode(addr, []byte{
			byte(PUSH1), 0x00,
			byte(PUSH1), 0x00,
			byte(MSTORE),
		})

		if _, err := tvm.interpreter.Run(contract); !errors.Is(err, ErrOutOfEnergy) {
			t.Fatalf("run error = %v, want out of energy", err)
		}
		// The two PUSH1 instructions each successfully charge 3 raw / 4 billed.
		// MSTORE's memory charge is rejected and therefore contributes no raw
		// execution work even though the top-level VM will burn the remainder.
		if got := tvm.RawEnergyUsage(); got != 6 {
			t.Fatalf("raw execution energy = %d, want 6", got)
		}
	})
}

// newTestTVMWithFactor returns a TVM with DynamicEnergy on and a pre-seeded
// contract-state factor so that the returned multiplier is
// factor + DynamicEnergyFactorDecimal (i.e. factor=5000 → 1.5×).
func newTestTVMWithFactor(t *testing.T, addr tcommon.Address, factor int64) (*TVM, *state.StateDB) {
	t.Helper()
	tvm, stateDB, dp := newTestTVMWithDB(t)
	dp.SetCurrentCycleNumber(10)
	dp.Set("dynamic_energy_threshold", 0)
	dp.SetDynamicEnergyIncreaseFactor(2000)
	dp.SetDynamicEnergyMaxFactor(10000)
	cs := types.NewContractState(10)
	cs.SetEnergyFactor(factor)
	_ = stateDB.WriteContractState(addr, cs)
	return tvm, stateDB
}

// TestInterpreter_DynamicEnergyPenalty_MemoryOps verifies that the dynamic-
// energy factor multiplies the *full* op cost — including memory-expansion
// and per-word copy costs — not just the static table entry.
//
// Regression: before the fix, MSTORE/CODECOPY had energyCost=0 in the jump
// table; only the inline `contract.UseEnergy` path charged them, bypassing
// the factor entirely. java-tron VM.play charges factor on the full
// `op.getEnergyCost(program)` return value.
// TestUseEnergy_DynamicPenaltySingleFloorAcrossChunks pins the fix for the
// per-chunk penalty truncation: an opcode that charges its base across multiple
// useEnergy calls must accrue a penalty equal to a SINGLE floor over the whole
// op cost (java VM.play computes one `energy*factor/DECIMAL - energy`). Two base-3
// chunks at 1.5×: java penalty = floor(6*1.5)-6 = 3 → total 9; the old per-chunk
// flooring gave (floor(4.5)-3)+(floor(4.5)-3) = 1+1 = 2 → total 8 (undercharge).
func TestUseEnergy_DynamicPenaltySingleFloorAcrossChunks(t *testing.T) {
	tvm, _, _ := newTestTVMWithDB(t)
	in := tvm.interpreter
	in.tvmConfig.DynamicEnergy = true
	in.factor = 15000  // 1.5×
	in.opBaseAccum = 0 // start of an op (loop resets this per op)

	contract := NewContract(tcommon.Address{}, tcommon.Address{0x41, 0x01}, 0, 1_000_000)
	if !in.useEnergy(contract, 3) {
		t.Fatal("chunk1 out of energy")
	}
	if !in.useEnergy(contract, 3) {
		t.Fatal("chunk2 out of energy")
	}
	if used := uint64(1_000_000) - contract.Energy; used != 9 {
		t.Fatalf("two base-3 chunks at 1.5x: charged %d, want 9 (single floor); old per-chunk gave 8", used)
	}
	if got := tvm.EnergyPenaltyTotal; got != 3 {
		t.Fatalf("two base-3 chunks penalty: got %d, want 3", got)
	}
}

func TestUseEnergy_DynamicPenaltyExcludesRejectedCharge(t *testing.T) {
	tvm, _, _ := newTestTVMWithDB(t)
	in := tvm.interpreter
	in.tvmConfig.DynamicEnergy = true
	in.factor = 20_000 // 2x: base 3 needs 6 total and carries 3 penalty.
	in.opBaseAccum = 0

	contract := NewContract(tcommon.Address{}, tcommon.Address{0x41, 0x01}, 0, 5)
	if in.useEnergy(contract, 3) {
		t.Fatal("charge unexpectedly fit within the energy limit")
	}
	if got := tvm.EnergyPenaltyTotal; got != 0 {
		t.Fatalf("rejected dynamic-energy charge added penalty: got %d, want 0", got)
	}
}

func TestUseEnergy_DynamicPenaltyRollsBackEarlierChunksWhenOpcodeRejected(t *testing.T) {
	tvm, _, _ := newTestTVMWithDB(t)
	in := tvm.interpreter
	in.tvmConfig.DynamicEnergy = true
	in.factor = 15_000 // 1.5x: each base-100 chunk needs 150 energy.
	in.opBaseAccum = 0
	in.opPenaltyCharged = 0
	tvm.EnergyPenaltyTotal = 7 // penalty from an already completed opcode/frame.

	contract := NewContract(tcommon.Address{}, tcommon.Address{0x41, 0x01}, 0, 250)
	if !in.useEnergy(contract, 100) {
		t.Fatal("first opcode chunk unexpectedly ran out of energy")
	}
	if got := tvm.EnergyPenaltyTotal; got != 57 {
		t.Fatalf("total with provisional first-chunk penalty = %d, want 57", got)
	}
	if in.useEnergy(contract, 100) {
		t.Fatal("second opcode chunk unexpectedly fit within the energy limit")
	}
	if got := tvm.EnergyPenaltyTotal; got != 7 {
		t.Fatalf("rejected multi-chunk opcode penalty total = %d, want prior 7", got)
	}
	if got := contract.Energy; got != 100 {
		t.Fatalf("earlier admitted base+penalty charge left %d energy, want 100", got)
	}
}

func TestInterpreter_DynamicEnergyPenalty_MemoryOps(t *testing.T) {
	// Factor 5000 → effective multiplier 15000/10000 = 1.5×.
	// All arithmetic below is verified against java-tron's VM.play formula:
	//   penalty = energy * factor / DECIMAL - energy  (integer division)
	//   total   = energy + penalty
	const (
		factor  int64  = 5000 // stored EnergyFactor; effective = 15000 = 1.5×
		decimal uint64 = 10000
	)
	scaled := func(base uint64) uint64 {
		return base * uint64(factor+int64(decimal)) / decimal
	}

	t.Run("MSTORE_memory_expansion", func(t *testing.T) {
		addr := tcommon.Address{0x41, 0xA1}
		tvm, _ := newTestTVMWithFactor(t, addr, factor)

		// PUSH1 0x80  PUSH1 0x40  MSTORE  STOP
		// MSTORE offset=0x40=64, size=32 → newSize=96 bytes = 3 words.
		// memEnergyCost(96) = 3*3 + 9/512 = 9. MSTORE base = 0 (no #65).
		// PUSH1 base=3 each. STOP=0.
		code := []byte{
			byte(PUSH1), 0x80,
			byte(PUSH1), 0x40,
			byte(MSTORE),
			byte(STOP),
		}
		contract := NewContract(tcommon.Address{0x41, 0x00}, addr, 0, 100_000)
		contract.SetCode(addr, code)

		_, err := tvm.interpreter.Run(contract)
		if err != nil {
			t.Fatalf("run: %v", err)
		}

		// Expected energy:
		//   2 × PUSH1 @ 3 base = 6 raw → scaled: 2 × scaled(3) = 2×4 = 8
		//   MSTORE: base=0, mem=9  → total=9 raw → scaled: scaled(9) = 13
		//   STOP: 0
		// Total charged = 8 + 13 = 21. Raw = 6 + 9 = 15.
		wantCharged := uint64(2)*scaled(3) + scaled(9)
		wantRaw := uint64(2*3 + 9)
		used := uint64(100_000) - contract.Energy
		if used != wantCharged {
			t.Errorf("MSTORE energy charged: got %d, want %d", used, wantCharged)
		}
		if got := tvm.EnergyPenaltyTotal; got != wantCharged-wantRaw {
			t.Errorf("MSTORE penalty total: got %d, want %d", got, wantCharged-wantRaw)
		}
	})

	t.Run("CODECOPY_word_cost", func(t *testing.T) {
		addr := tcommon.Address{0x41, 0xA2}
		tvm, _ := newTestTVMWithFactor(t, addr, factor)

		// PUSH1 0x04  PUSH1 0x00  PUSH1 0x00  CODECOPY  STOP
		// Copies 4 bytes from code[0] to mem[0]. words=1, memDelta(32)=3,
		// copy=3*1=3, total CODECOPY=6 raw.
		code := []byte{
			byte(PUSH1), 0x04,
			byte(PUSH1), 0x00,
			byte(PUSH1), 0x00,
			byte(CODECOPY),
			byte(STOP),
		}
		contract := NewContract(tcommon.Address{0x41, 0x00}, addr, 0, 100_000)
		contract.SetCode(addr, code)

		_, err := tvm.interpreter.Run(contract)
		if err != nil {
			t.Fatalf("run: %v", err)
		}

		// 3 × PUSH1@3 = 9 raw → 3×scaled(3) = 12
		// CODECOPY: mem=3, copy=3 → 6 raw → scaled(6) = 9
		// STOP: 0
		wantCharged := uint64(3)*scaled(3) + scaled(6)
		wantRaw := uint64(3*3 + 6)
		used := uint64(100_000) - contract.Energy
		if used != wantCharged {
			t.Errorf("CODECOPY energy charged: got %d, want %d", used, wantCharged)
		}
		if got := tvm.EnergyPenaltyTotal; got != wantCharged-wantRaw {
			t.Errorf("CODECOPY penalty total: got %d, want %d", got, wantCharged-wantRaw)
		}
	})

	t.Run("no_penalty_when_flag_off", func(t *testing.T) {
		// With DynamicEnergy disabled the factor must be ignored even if the
		// ContractState has a large stored factor.
		addr := tcommon.Address{0x41, 0xA3}
		tvm, stateDB := newTestTVMWithFactor(t, addr, 10000) // would be 2.0× if applied

		// Disable the flag after seeding state.
		tvm.cfg.DynamicEnergy = false
		tvm.interpreter.tvmConfig.DynamicEnergy = false
		// Wipe the ContractState so the interpreter doesn't load a factor.
		cs := types.NewContractState(10)
		cs.SetEnergyFactor(10000)
		_ = stateDB.WriteContractState(addr, cs)

		code := []byte{
			byte(PUSH1), 0x80,
			byte(PUSH1), 0x40,
			byte(MSTORE),
			byte(STOP),
		}
		contract := NewContract(tcommon.Address{0x41, 0x00}, addr, 0, 100_000)
		contract.SetCode(addr, code)

		if _, err := tvm.interpreter.Run(contract); err != nil {
			t.Fatalf("run: %v", err)
		}
		// Same as TestMemoryOpsBaseEnergy_DefaultMatchesJava: 15 base, no penalty.
		if used := uint64(100_000) - contract.Energy; used != 15 {
			t.Errorf("no-penalty MSTORE: got %d, want 15", used)
		}
		if got := tvm.EnergyPenaltyTotal; got != 0 {
			t.Errorf("disabled dynamic-energy penalty total: got %d, want 0", got)
		}
	})

	t.Run("MLOAD_memory_expansion_with_factor", func(t *testing.T) {
		addr := tcommon.Address{0x41, 0xA4}
		tvm, _ := newTestTVMWithFactor(t, addr, factor)

		// PUSH1 0x40  MLOAD  STOP
		// MLOAD offset=0x40=64, size=32 → newSize=96, memDelta=9. base=0 (no #65).
		code := []byte{
			byte(PUSH1), 0x40,
			byte(MLOAD),
			byte(STOP),
		}
		contract := NewContract(tcommon.Address{0x41, 0x00}, addr, 0, 100_000)
		contract.SetCode(addr, code)

		_, err := tvm.interpreter.Run(contract)
		if err != nil {
			t.Fatalf("run: %v", err)
		}

		// PUSH1@3 scaled + MLOAD mem=9 scaled.
		wantCharged := scaled(3) + scaled(9)
		wantRaw := uint64(3 + 9)
		used := uint64(100_000) - contract.Energy
		if used != wantCharged {
			t.Errorf("MLOAD energy charged: got %d, want %d", used, wantCharged)
		}
		if got := tvm.EnergyPenaltyTotal; got != wantCharged-wantRaw {
			t.Errorf("MLOAD penalty total: got %d, want %d", got, wantCharged-wantRaw)
		}
	})
}

type noopParityTracer struct{}

func (noopParityTracer) CaptureStart(tcommon.Address, tcommon.Address, bool, []byte, uint64, int64) {}
func (noopParityTracer) CaptureEnd([]byte, uint64, error)                                           {}
func (noopParityTracer) CaptureEnter(OpCode, tcommon.Address, tcommon.Address, []byte, uint64, int64) {
}
func (noopParityTracer) CaptureExit([]byte, uint64, error) {}
func (noopParityTracer) CaptureState(uint64, OpCode, uint64, uint64, *ScopeContext, []byte, int, error) {
}
func (noopParityTracer) CaptureFault(uint64, OpCode, uint64, uint64, *ScopeContext, int, error) {}

func TestRunBaseEnergyDynamicEnergy1xParityWithGeneralLoop(t *testing.T) {
	parentAddr := tcommon.Address{0x41, 0xb1}
	childAddr := tcommon.Address{0x41, 0xb2}

	// Child runs with 2.0x dynamic energy penalty (stored factor=10_000 -> effective 20_000).
	childCode := []byte{
		byte(PUSH1), 0x05, byte(PUSH1), 0x07, byte(ADD),
		byte(PUSH1), 0x00, byte(MSTORE),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
	}

	// Parent runs at 1.0x (stored factor=0) and exercises PUSH0, SHL, SHR, PUSH1/2/4,
	// DUP, SWAP, MSTORE/MLOAD, and a nested CALL into penalized childAddr.
	nestedCallCode := []byte{
		byte(PUSH0), byte(PUSH1), 0x02, byte(PUSH1), 0x04, byte(SHL),
		byte(PUSH1), 0x01, byte(SHR), byte(DUP1), byte(SWAP1), byte(POP),
		byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x00, byte(MLOAD), byte(POP),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
		byte(PUSH1), 0x00, byte(PUSH20),
	}
	nestedCallCode = append(nestedCallCode, childAddr[1:]...)
	nestedCallCode = append(nestedCallCode,
		byte(PUSH2), 0x4e, 0x20, // 20_000 gas
		byte(CALL), byte(POP),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
	)

	cases := []struct {
		name           string
		code           []byte
		energy         uint64
		shanghai       bool
		constantinople bool
		higherMem      bool
	}{
		{name: "nested_1x_to_2x_call", code: nestedCallCode, energy: 100_000, shanghai: true, constantinople: true, higherMem: true},
		{name: "stop_and_stack_ops", code: []byte{byte(PUSH0), byte(PUSH2), 0x12, 0x34, byte(PUSH4), 1, 2, 3, 4, byte(DUP2), byte(SWAP1), byte(ADD), byte(POP), byte(STOP)}, energy: 10_000, shanghai: true, constantinople: true},
		{name: "falloff_end", code: []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD)}, energy: 10_000},
		{name: "static_ooe", code: []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD)}, energy: 7},
		{name: "dynamic_mload_ooe", code: []byte{byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x00, byte(MLOAD)}, energy: 13, higherMem: true},
		{name: "bad_jump", code: []byte{byte(PUSH1), 0x09, byte(JUMP)}, energy: 10_000},
		{name: "underflow", code: []byte{byte(PUSH1), 0x01, byte(ADD)}, energy: 10_000},
		{name: "push0_pre_shanghai_invalid", code: []byte{byte(PUSH0)}, energy: 10_000, shanghai: false},
		{name: "shl_pre_constantinople_invalid", code: []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x01, byte(SHL)}, energy: 10_000, constantinople: false},
		{name: "shl_shr_large_shift_zeroes", code: []byte{
			byte(PUSH1), 0xff, byte(PUSH2), 0x01, 0x00, byte(SHL),
			byte(PUSH1), 0xff, byte(PUSH2), 0x01, 0x00, byte(SHR),
			byte(OR), byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
		}, energy: 10_000, constantinople: true},
	}

	type runResult struct {
		ret           []byte
		errStr        string
		energyErrStr  string
		energyLeft    uint64
		penalty       uint64
		rawTotal      uint64
		parentCSUsage int64
		childCSUsage  int64
	}

	execCase := func(code []byte, energy uint64, shanghai, constantinople, higherMem, forceGeneral bool) runResult {
		tvm, sdb, dp := newTestTVMWithDB(t)
		defer ReleaseTVM(tvm)
		dp.SetAllowDynamicEnergy(true)
		dp.SetCurrentCycleNumber(5)
		dp.SetDynamicEnergyThreshold(1_000_000)
		dp.SetDynamicEnergyIncreaseFactor(2_000)
		dp.SetDynamicEnergyMaxFactor(34_000)

		sdb.CreateAccount(parentAddr, 2)
		sdb.CreateAccount(childAddr, 2)
		sdb.SetCode(parentAddr, code)
		sdb.SetCode(childAddr, childCode)

		pcs := types.NewContractState(5)
		pcs.SetEnergyFactor(0) // 1.0x
		_ = sdb.WriteContractState(parentAddr, pcs)

		ccs := types.NewContractState(5)
		ccs.SetEnergyFactor(10_000) // 2.0x
		_ = sdb.WriteContractState(childAddr, ccs)

		cfg := TVMConfig{
			DynamicEnergy:                   true,
			Shanghai:                        shanghai,
			Constantinople:                  constantinople,
			HigherLimitForMaxCpuTimeOfOneTx: higherMem,
		}
		if forceGeneral {
			cfg.Tracer = noopParityTracer{}
		}
		runTVM := NewTVM(sdb, dp, tcommon.Address{0x41, 0x01}, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
		defer ReleaseTVM(runTVM)
		ret, left, err := runTVM.Call(tcommon.Address{0x41, 0x01}, parentAddr, nil, energy, 0)
		errStr := ""
		if err != nil {
			errStr = err.Error()
		}
		energyErrStr := ""
		if runTVM.interpreter != nil && runTVM.interpreter.energyErr != nil {
			energyErrStr = runTVM.interpreter.energyErr.Error()
		}
		var pUsage, cUsage int64
		if cs := sdb.ReadContractState(parentAddr); cs != nil {
			pUsage = cs.EnergyUsage()
		}
		if cs := sdb.ReadContractState(childAddr); cs != nil {
			cUsage = cs.EnergyUsage()
		}
		return runResult{
			ret:           ret,
			errStr:        errStr,
			energyErrStr:  energyErrStr,
			energyLeft:    left,
			penalty:       runTVM.EnergyPenaltyTotal,
			rawTotal:      runTVM.rawEnergyUsage,
			parentCSUsage: pUsage,
			childCSUsage:  cUsage,
		}
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fast := execCase(tc.code, tc.energy, tc.shanghai, tc.constantinople, tc.higherMem, false)
			ref := execCase(tc.code, tc.energy, tc.shanghai, tc.constantinople, tc.higherMem, true)
			if !bytes.Equal(fast.ret, ref.ret) || fast.errStr != ref.errStr ||
				fast.energyErrStr != ref.energyErrStr ||
				fast.energyLeft != ref.energyLeft || fast.penalty != ref.penalty ||
				fast.rawTotal != ref.rawTotal || fast.parentCSUsage != ref.parentCSUsage ||
				fast.childCSUsage != ref.childCSUsage {
				t.Fatalf("1.0x fast-loop parity mismatch:\nfast=%+v\nref =%+v", fast, ref)
			}
		})
	}
}

// TestRunDynamicEnergyFastLoopParityWithGeneralLoop verifies EXEC-06:
// runDynamicEnergy (factor > 10_000) matches the generic interpreter loop
// bit-for-bit across factors {10_000, 10_001, 12_345, 18_000, 34_000} for
// arithmetic, pushes, jumps, memory expansion, nested calls, mid-op OOE,
// multi-part OOE, REVERT, STOP, and RETURN.
func TestRunDynamicEnergyFastLoopParityWithGeneralLoop(t *testing.T) {
	parentAddr := tcommon.Address{0x41, 0xc1}
	childAddr := tcommon.Address{0x41, 0xc2}

	childCode := []byte{
		byte(PUSH1), 0x05, byte(PUSH1), 0x07, byte(ADD),
		byte(PUSH1), 0x00, byte(MSTORE),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
	}

	// Rich arithmetic + shifts (incl. SAR) + comparisons + JUMPI loop + memory + RETURN.
	// Computes sum of 1..5 in a loop, exercises SAR on negative word, returns 32B result.
	loopAndArithCode := []byte{
		byte(PUSH0),       // pc=0: sum = 0
		byte(PUSH1), 0x05, // pc=1..2: i = 5
		// pc=3: JUMPDEST
		byte(JUMPDEST),
		byte(DUP1), byte(ISZERO), byte(PUSH1), 0x14, byte(JUMPI), // pc=4..8: if i == 0 -> done (pc=20 = 0x14)
		byte(SWAP1), byte(DUP2), byte(ADD), byte(SWAP1), // pc=9..12: sum += i
		byte(PUSH1), 0x01, byte(SWAP1), byte(SUB), // pc=13..16: i--
		byte(PUSH1), 0x03, byte(JUMP), // pc=17..19: -> pc=3
		// pc=20 (0x14): JUMPDEST
		byte(JUMPDEST),
		byte(POP), // pc=21: drop i, stack=[15]
		// Exercise MUL, DIV, MOD, NOT, SAR, AND, CALLDATALOAD, XOR, MSTORE, MLOAD, DUP1, GAS
		byte(PUSH1), 0x03, byte(MUL), // 15 * 3 = 45
		byte(PUSH1), 0x02, byte(SWAP1), byte(DIV), // 45 / 2 = 22
		byte(PUSH1), 0x07, byte(SWAP1), byte(MOD), // 22 % 7 = 1
		byte(PUSH1), 0x00, byte(NOT), // -1
		byte(PUSH1), 0x04, byte(SAR), // -1 >> 4 = -1
		byte(AND),                                        // 1 & -1 = 1
		byte(PUSH1), 0x00, byte(CALLDATALOAD), byte(XOR), // (0x12345678<<224) ^ 1
		byte(PUSH1), 0x00, byte(MSTORE), // mem[0..32] = val
		byte(PUSH1), 0x00, byte(MLOAD), // hit memBaseCost with memExpansionCost==0
		byte(PUSH1), 0x20, byte(MSTORE), // trigger memExpansionCost > 0 via slowPath
		byte(PUSH1), 0x20, byte(MLOAD), // inline MLOAD on already-expanded slot
		byte(DUP1),                      // keep operand for GAS ^ val
		byte(PUSH1), 0x00, byte(MSTORE), // inline MSTORE on already-expanded slot
		byte(GAS), byte(XOR),
		byte(PUSH1), 0x00, byte(MSTORE),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
	}
	if loopAndArithCode[0x03] != byte(JUMPDEST) || loopAndArithCode[0x14] != byte(JUMPDEST) {
		t.Fatalf("loopAndArithCode jump targets invalid: pc=0x03 is %v, pc=0x14 is %v",
			OpCode(loopAndArithCode[0x03]), OpCode(loopAndArithCode[0x14]))
	}

	// Nested CALL from penalized parent into penalized child.
	nestedCode := []byte{
		byte(PUSH1), 0x10, byte(PUSH1), 0x20, byte(ADD),
		byte(PUSH1), 0x00, byte(MSTORE),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
		byte(PUSH1), 0x00, byte(PUSH20),
	}
	nestedCode = append(nestedCode, childAddr[1:]...)
	nestedCode = append(nestedCode,
		byte(PUSH2), 0x4e, 0x20,
		byte(CALL), byte(POP),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
	)

	// Multi-part OOE: MSTORE at offset 0x4000 triggers memBaseCost + large memExpansionCost.
	multiPartOOECode := []byte{
		byte(PUSH1), 0x01, byte(PUSH2), 0x40, 0x00, byte(MSTORE), byte(STOP),
	}

	// Revert with return payload.
	revertCode := []byte{
		byte(PUSH1), 0xde, byte(PUSH1), 0x00, byte(MSTORE),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(REVERT),
	}

	// Dynamic inline MLOAD OOE (after memory is expanded by MSTORE, MLOAD at 0 has memExpansionCost==0).
	inlineMloadOOECode := []byte{
		byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(MSTORE),
		byte(PUSH1), 0x00, byte(MLOAD), byte(STOP),
	}

	constEnergy := func(e uint64) func(int64) uint64 {
		return func(int64) uint64 { return e }
	}
	// Exact factor-specific energy leaving MLOAD 1 energy short after
	// PUSH1(3), PUSH1(3), MSTORE(EnergySpecial=1 + memExp=3 = 4), PUSH1(3) all succeed.
	mloadTightEnergy := func(factor int64) uint64 {
		pushCost := EnergyVeryLow + applyDynamicEnergyPenalty(EnergyVeryLow, factor)
		mstoreBase := EnergySpecial + EnergyMemory
		mstoreCost := mstoreBase + applyDynamicEnergyPenalty(mstoreBase, factor)
		mloadCost := EnergySpecial + applyDynamicEnergyPenalty(EnergySpecial, factor)
		return 3*pushCost + mstoreCost + mloadCost - 1
	}

	cases := []struct {
		name          string
		code          []byte
		energyFor     func(factor int64) uint64
		higherMem     bool
		wantErrSubstr string
		wantRetLen    int
		checkRet      func(t *testing.T, ret []byte)
	}{
		{
			name:       "loop_arith_sar_mem_return",
			code:       loopAndArithCode,
			energyFor:  constEnergy(200_000),
			higherMem:  true,
			wantRetLen: 32,
			checkRet: func(t *testing.T, ret []byte) {
				if ret[0] != 0x12 || ret[1] != 0x34 || ret[2] != 0x56 || ret[3] != 0x78 {
					t.Fatalf("unexpected loop_arith_sar_mem_return payload prefix: %x", ret)
				}
			},
		},
		{
			name:       "nested_penalized_call",
			code:       nestedCode,
			energyFor:  constEnergy(200_000),
			higherMem:  true,
			wantRetLen: 32,
			checkRet: func(t *testing.T, ret []byte) {
				if ret[31] != 0x0c {
					t.Fatalf("nested child return mismatch: got %x, want 0x0c", ret)
				}
			},
		},
		{
			name:          "mid_op_static_ooe",
			code:          loopAndArithCode,
			energyFor:     constEnergy(45),
			higherMem:     true,
			wantErrSubstr: "Not enough energy for ",
		},
		{
			name:          "multi_part_mstore_ooe",
			code:          multiPartOOECode,
			energyFor:     constEnergy(40),
			higherMem:     true,
			wantErrSubstr: "Not enough energy for 'MSTORE' operation executing",
		},
		{
			name:          "inline_mload_ooe_tight",
			code:          inlineMloadOOECode,
			energyFor:     mloadTightEnergy,
			higherMem:     true,
			wantErrSubstr: "Not enough energy for 'MLOAD' operation executing",
		},
		{
			name:          "revert_with_payload",
			code:          revertCode,
			energyFor:     constEnergy(50_000),
			higherMem:     true,
			wantErrSubstr: ErrExecutionReverted.Error(),
			wantRetLen:    32,
			checkRet: func(t *testing.T, ret []byte) {
				if ret[31] != 0xde {
					t.Fatalf("revert payload mismatch: got %x, want 0xde", ret)
				}
			},
		},
		{
			name:      "stop_simple",
			code:      []byte{byte(PUSH1), 0x09, byte(PUSH1), 0x03, byte(SUB), byte(POP), byte(STOP)},
			energyFor: constEnergy(10_000),
			higherMem: true,
		},
		{
			name:          "bad_jump",
			code:          []byte{byte(PUSH1), 0x7f, byte(JUMP)},
			energyFor:     constEnergy(10_000),
			higherMem:     true,
			wantErrSubstr: "Operation with pc isn't 'JUMPDEST': PC[127];",
		},
		{
			name:          "underflow",
			code:          []byte{byte(PUSH1), 0x01, byte(ADD)},
			energyFor:     constEnergy(10_000),
			higherMem:     true,
			wantErrSubstr: "Expected stack size 2 but actual 1;",
		},
		{
			name:      "falloff_end",
			code:      []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(MUL), byte(POP)},
			energyFor: constEnergy(10_000),
			higherMem: false,
		},
	}

	factors := []int64{10_000, 10_001, 12_345, 18_000, 34_000}

	type runResult struct {
		ret           []byte
		errStr        string
		energyErrStr  string
		energyLeft    uint64
		penalty       uint64
		rawTotal      uint64
		parentCSUsage int64
		childCSUsage  int64
	}

	execCase := func(code []byte, energy uint64, effectiveFactor int64, higherMem, forceGeneral bool) runResult {
		tvm, sdb, dp := newTestTVMWithDB(t)
		defer ReleaseTVM(tvm)
		dp.SetAllowDynamicEnergy(true)
		dp.SetCurrentCycleNumber(5)
		dp.SetDynamicEnergyThreshold(1_000_000)
		dp.SetDynamicEnergyIncreaseFactor(2_000)
		dp.SetDynamicEnergyMaxFactor(34_000)

		sdb.CreateAccount(parentAddr, 2)
		sdb.CreateAccount(childAddr, 2)
		sdb.SetCode(parentAddr, code)
		sdb.SetCode(childAddr, childCode)

		storedFactor := effectiveFactor - types.DynamicEnergyFactorDecimal
		pcs := types.NewContractState(5)
		pcs.SetEnergyFactor(storedFactor)
		_ = sdb.WriteContractState(parentAddr, pcs)

		ccs := types.NewContractState(5)
		ccs.SetEnergyFactor(storedFactor)
		_ = sdb.WriteContractState(childAddr, ccs)

		cfg := TVMConfig{
			DynamicEnergy:                   true,
			Shanghai:                        true,
			Constantinople:                  true,
			HigherLimitForMaxCpuTimeOfOneTx: higherMem,
		}
		if forceGeneral {
			cfg.Tracer = noopParityTracer{}
		}
		runTVM := NewTVM(sdb, dp, tcommon.Address{0x41, 0x01}, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
		defer ReleaseTVM(runTVM)
		ret, left, err := runTVM.Call(tcommon.Address{0x41, 0x01}, parentAddr, []byte{0x12, 0x34, 0x56, 0x78}, energy, 0)
		errStr := ""
		if err != nil {
			errStr = err.Error()
		}
		energyErrStr := ""
		if runTVM.interpreter != nil && runTVM.interpreter.energyErr != nil {
			energyErrStr = runTVM.interpreter.energyErr.Error()
		}
		var pUsage, cUsage int64
		if cs := sdb.ReadContractState(parentAddr); cs != nil {
			pUsage = cs.EnergyUsage()
		}
		if cs := sdb.ReadContractState(childAddr); cs != nil {
			cUsage = cs.EnergyUsage()
		}
		return runResult{
			ret:           ret,
			errStr:        errStr,
			energyErrStr:  energyErrStr,
			energyLeft:    left,
			penalty:       runTVM.EnergyPenaltyTotal,
			rawTotal:      runTVM.rawEnergyUsage,
			parentCSUsage: pUsage,
			childCSUsage:  cUsage,
		}
	}

	for _, factor := range factors {
		for _, tc := range cases {
			energy := tc.energyFor(factor)
			fast := execCase(tc.code, energy, factor, tc.higherMem, false)
			ref := execCase(tc.code, energy, factor, tc.higherMem, true)
			if !bytes.Equal(fast.ret, ref.ret) || fast.errStr != ref.errStr ||
				fast.energyErrStr != ref.energyErrStr ||
				fast.energyLeft != ref.energyLeft || fast.penalty != ref.penalty ||
				fast.rawTotal != ref.rawTotal || fast.parentCSUsage != ref.parentCSUsage ||
				fast.childCSUsage != ref.childCSUsage {
				t.Fatalf("factor=%d case=%s parity mismatch:\nfast=%+v\nref =%+v", factor, tc.name, fast, ref)
			}
			if tc.wantErrSubstr == "" {
				if fast.errStr != "" {
					t.Fatalf("factor=%d case=%s unexpected error: %s", factor, tc.name, fast.errStr)
				}
			} else {
				if !strings.Contains(fast.errStr, tc.wantErrSubstr) {
					t.Fatalf("factor=%d case=%s err=%q, want substring %q", factor, tc.name, fast.errStr, tc.wantErrSubstr)
				}
			}
			if tc.wantRetLen > 0 && len(fast.ret) != tc.wantRetLen {
				t.Fatalf("factor=%d case=%s ret len=%d, want %d", factor, tc.name, len(fast.ret), tc.wantRetLen)
			}
			if tc.checkRet != nil {
				tc.checkRet(t, fast.ret)
			}
		}
	}
}

// TestSHA3DynamicEnergySingleChargeOOEParity verifies that opSHA3 charges
// memCost + EnergySHA3 + EnergySHA3Word*words in a single useEnergy call before
// resizing memory so OOE error fields, rawEnergyUsage, and ContractState usage
// match java-tron VM.play (39/39/12/39 for PUSH1 32, PUSH1 0, SHA3 at 2.0x).
func TestSHA3DynamicEnergySingleChargeOOEParity(t *testing.T) {
	addr := tcommon.Address{0x41, 0xc5}
	code := []byte{byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(SHA3), byte(STOP)}

	for _, forceGeneral := range []bool{false, true} {
		mode := "fast"
		if forceGeneral {
			mode = "general"
		}
		t.Run(mode, func(t *testing.T) {
			baseTVM, sdb, dp := newTestTVMWithDB(t)
			ReleaseTVM(baseTVM)
			dp.SetAllowDynamicEnergy(true)
			dp.SetCurrentCycleNumber(5)
			dp.SetDynamicEnergyThreshold(1_000_000)
			dp.SetDynamicEnergyIncreaseFactor(2_000)
			dp.SetDynamicEnergyMaxFactor(34_000)

			sdb.CreateAccount(addr, 2)
			sdb.SetCode(addr, code)
			cs := types.NewContractState(5)
			cs.SetEnergyFactor(10_000) // effective factor = 20_000 (2.0x)
			_ = sdb.WriteContractState(addr, cs)

			cfg := TVMConfig{DynamicEnergy: true, Shanghai: true, Constantinople: true}
			if forceGeneral {
				cfg.Tracer = noopParityTracer{}
			}
			tvm := NewTVM(sdb, dp, tcommon.Address{0x41, 0x01}, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
			defer ReleaseTVM(tvm)

			// 1. Direct interpreter.Run check (no Call snapshot revert): verifies exact
			// outOfEnergyError fields, rawEnergyUsage, EnergyPenaltyTotal, and ContractState.EnergyUsage.
			contract := NewContract(tcommon.Address{0x41, 0x01}, addr, 0, 20)
			contract.SetCode(addr, code)
			tvm.Depth = 1
			_, err := tvm.interpreter.Run(contract)
			var ooe outOfEnergyError
			if !errors.As(err, &ooe) {
				t.Fatalf("expected outOfEnergyError, got %T (%v)", err, err)
			}
			if ooe.op != SHA3 || ooe.invokeLimit != 20 || ooe.opEnergy != 39 ||
				ooe.penaltyEnergy != 39 || ooe.usedEnergy != 12 || !ooe.hasPenalty {
				t.Fatalf("SHA3 OOE fields mismatch: got %+v, want op=SHA3 limit=20 opEnergy=39 penalty=39 used=12 hasPenalty=true", ooe)
			}
			if contract.Energy != 8 || contract.EnergyUsed != 12 {
				t.Fatalf("contract energy mismatch: left=%d used=%d, want left=8 used=12", contract.Energy, contract.EnergyUsed)
			}
			if tvm.rawEnergyUsage != 6 {
				t.Fatalf("tvm.rawEnergyUsage = %d, want 6 (two PUSH1s only; uncharged SHA3=39 excluded)", tvm.rawEnergyUsage)
			}
			if tvm.EnergyPenaltyTotal != 6 {
				t.Fatalf("tvm.EnergyPenaltyTotal = %d, want 6", tvm.EnergyPenaltyTotal)
			}
			if gotUsage := sdb.ReadContractState(addr).EnergyUsage(); gotUsage != 45 {
				t.Fatalf("ContractState.EnergyUsage = %d, want 45 (6 + 39)", gotUsage)
			}

			// 2. Top-level tvm.Call check: confirms identical OOE error + rawEnergyUsage.
			tvm2 := NewTVM(sdb, dp, tcommon.Address{0x41, 0x01}, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
			defer ReleaseTVM(tvm2)
			_, left, err2 := tvm2.Call(tcommon.Address{0x41, 0x01}, addr, nil, 20, 0)
			var ooe2 outOfEnergyError
			if !errors.As(err2, &ooe2) || ooe2 != ooe || left != 0 || tvm2.rawEnergyUsage != 6 || tvm2.EnergyPenaltyTotal != 6 {
				t.Fatalf("tvm.Call SHA3 OOE mismatch: ooe2=%+v left=%d raw=%d pen=%d", ooe2, left, tvm2.rawEnergyUsage, tvm2.EnergyPenaltyTotal)
			}
		})
	}
}

// TestFastLoopsClearStaleChildEnergyErrInSlowPath verifies that both
// runBaseEnergy (1.0x) and runDynamicEnergy (>1.0x) clear interpreter.energyErr
// unconditionally in slowPath (including fixed-cost ops like ORIGIN and unknown
// opcodes after inline ops), matching the general Run loop after catching a
// child frame's OOE.
func TestFastLoopsClearStaleChildEnergyErrInSlowPath(t *testing.T) {
	parentAddr := tcommon.Address{0x41, 0xc6}
	childAddr := tcommon.Address{0x41, 0xc7}
	// Child tries to run SSTORE with tiny forwarded energy -> triggers OOE and sets interpreter.energyErr.
	childCode := []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(SSTORE), byte(STOP)}

	buildParent := func(tail ...byte) []byte {
		var code []byte
		code = append(code,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x00, byte(PUSH20),
		)
		code = append(code, childAddr[1:]...)
		// Forward only 20 energy to child so child hits OOE on SSTORE.
		code = append(code, byte(PUSH1), 0x14, byte(CALL))
		code = append(code, tail...)
		return code
	}

	subcases := []struct {
		name      string
		code      []byte
		wantError bool
	}{
		{
			name: "inline_POP_then_slowPath_fixed_cost_ORIGIN",
			// POP is inline; ORIGIN hits slowPath with operation.energyCost = EnergyBase > 0, then falls off end.
			code: buildParent(byte(POP), byte(ORIGIN)),
		},
		{
			name: "inline_POP_then_unknown_opcode",
			// POP sets hasLastOp=true; unknown 0xef hits slowPath operation.execute==nil else-if hasLastOp.
			code:      buildParent(byte(POP), 0xef),
			wantError: true,
		},
	}

	for _, factor := range []int64{10_000, 18_000} {
		for _, sc := range subcases {
			for _, forceGeneral := range []bool{false, true} {
				baseTVM, sdb, dp := newTestTVMWithDB(t)
				ReleaseTVM(baseTVM)
				dp.SetAllowDynamicEnergy(true)
				dp.SetCurrentCycleNumber(5)
				dp.SetDynamicEnergyThreshold(1_000_000)
				dp.SetDynamicEnergyIncreaseFactor(2_000)
				dp.SetDynamicEnergyMaxFactor(34_000)

				sdb.CreateAccount(parentAddr, 2)
				sdb.CreateAccount(childAddr, 2)
				sdb.SetCode(parentAddr, sc.code)
				sdb.SetCode(childAddr, childCode)

				pcs := types.NewContractState(5)
				pcs.SetEnergyFactor(factor - types.DynamicEnergyFactorDecimal)
				_ = sdb.WriteContractState(parentAddr, pcs)

				cfg := TVMConfig{DynamicEnergy: true, Shanghai: true, Constantinople: true}
				if forceGeneral {
					cfg.Tracer = noopParityTracer{}
				}
				tvm := NewTVM(sdb, dp, tcommon.Address{0x41, 0x01}, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
				_, _, err := tvm.Call(tcommon.Address{0x41, 0x01}, parentAddr, nil, 100_000, 0)
				if sc.wantError && err == nil {
					t.Fatalf("factor=%d case=%s general=%v: expected error", factor, sc.name, forceGeneral)
				}
				if !sc.wantError && err != nil {
					t.Fatalf("factor=%d case=%s general=%v: unexpected error: %v", factor, sc.name, forceGeneral, err)
				}
				if tvm.interpreter.energyErr != nil {
					t.Fatalf("factor=%d case=%s general=%v: stale child interpreter.energyErr not cleared: %v",
						factor, sc.name, forceGeneral, tvm.interpreter.energyErr)
				}
				ReleaseTVM(tvm)
			}
		}
	}
}

// TestContractStateReuseLeafReentrantAndRevert verifies EXEC-16 across:
// (a) leaf frame ContractState reuse,
// (b) reentrant A -> A call accumulating both parent and child usage,
// (c) A -> DELEGATECALL B where B reverts (rolling back B's usage on A),
// (d) A -> CALL B where B succeeds.
func TestContractStateReuseLeafReentrantAndRevert(t *testing.T) {
	newEnv := func(t *testing.T, forceGeneral bool) (*TVM, *state.StateDB) {
		t.Helper()
		baseTVM, sdb, dp := newTestTVMWithDB(t)
		ReleaseTVM(baseTVM)
		dp.SetAllowDynamicEnergy(true)
		dp.SetCurrentCycleNumber(7)
		dp.SetDynamicEnergyThreshold(1_000_000)
		dp.SetDynamicEnergyIncreaseFactor(2_000)
		dp.SetDynamicEnergyMaxFactor(34_000)
		cfg := TVMConfig{DynamicEnergy: true, Constantinople: true, Shanghai: true}
		if forceGeneral {
			cfg.Tracer = noopParityTracer{}
		}
		tvm := NewTVM(sdb, dp, tcommon.Address{0x41, 0x01}, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
		t.Cleanup(func() { ReleaseTVM(tvm) })
		return tvm, sdb
	}

	addrA := tcommon.Address{0x41, 0xd1}
	addrB := tcommon.Address{0x41, 0xd2}

	t.Run("leaf_frame_reuse", func(t *testing.T) {
		tvm, sdb := newEnv(t, false)
		sdb.CreateAccount(addrA, 2)
		sdb.SetCode(addrA, []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD), byte(POP), byte(STOP)})
		cs := types.NewContractState(7)
		cs.SetEnergyFactor(5_000)
		_ = sdb.WriteContractState(addrA, cs)

		if _, _, err := tvm.Call(tcommon.Address{0x41, 0x01}, addrA, nil, 100_000, 0); err != nil {
			t.Fatalf("leaf call failed: %v", err)
		}
		// PUSH1(3) + PUSH1(3) + ADD(3) + POP(2) = 11 raw energy.
		if got := sdb.ReadContractState(addrA).EnergyUsage(); got != 11 {
			t.Fatalf("leaf EnergyUsage = %d, want 11", got)
		}
	})

	t.Run("reentrant_A_calls_A", func(t *testing.T) {
		// If CALLDATASIZE == 0: CALL self with 1 byte calldata, then STOP.
		// Else: PUSH1 1, PUSH1 2, ADD, POP, STOP.
		var reentrantCode []byte
		reentrantCode = append(reentrantCode,
			byte(CALLDATASIZE), byte(PUSH1), 0x29, byte(JUMPI), // if calldata > 0 -> pc=41
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, // retSize, retOff
			byte(PUSH1), 0x01, byte(PUSH1), 0x00, // argSize=1, argOff=0
			byte(PUSH1), 0x00, // value
			byte(PUSH20),
		)
		reentrantCode = append(reentrantCode, addrA[1:]...)
		reentrantCode = append(reentrantCode,
			byte(PUSH2), 0x4e, 0x20, // 20_000 gas
			byte(CALL), byte(POP), byte(STOP),
		)
		if len(reentrantCode) != 0x29 {
			t.Fatalf("unexpected reentrant JUMPDEST pc=%d, want %d", len(reentrantCode), 0x29)
		}
		reentrantCode = append(reentrantCode,
			byte(JUMPDEST), byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD), byte(POP), byte(STOP),
		)

		run := func(forceGeneral bool) (int64, uint64, uint64) {
			tvm, sdb := newEnv(t, forceGeneral)
			sdb.CreateAccount(addrA, 2)
			sdb.SetCode(addrA, reentrantCode)
			cs := types.NewContractState(7)
			cs.SetEnergyFactor(8_000)
			_ = sdb.WriteContractState(addrA, cs)
			_, left, err := tvm.Call(tcommon.Address{0x41, 0x01}, addrA, nil, 200_000, 0)
			if err != nil {
				t.Fatalf("reentrant call failed: %v", err)
			}
			return sdb.ReadContractState(addrA).EnergyUsage(), left, tvm.EnergyPenaltyTotal
		}
		fastUsage, fastLeft, fastPen := run(false)
		refUsage, refLeft, refPen := run(true)
		if fastUsage != refUsage || fastLeft != refLeft || fastPen != refPen {
			t.Fatalf("reentrant A->A mismatch: fast=(%d,%d,%d) ref=(%d,%d,%d)",
				fastUsage, fastLeft, fastPen, refUsage, refLeft, refPen)
		}
		// Parent raw (81, EnergyCall=40 on TRON) + child raw (27) = 108.
		if fastUsage != 108 {
			t.Fatalf("reentrant A->A EnergyUsage = %d, want 108 (parent 81 + child 27)", fastUsage)
		}
	})

	t.Run("delegatecall_B_reverts_rolls_back_B_usage", func(t *testing.T) {
		// B executes several ops then REVERTs (in A's address context).
		codeB := []byte{
			byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD), byte(POP),
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT),
		}
		var codeA []byte
		codeA = append(codeA,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		codeA = append(codeA, addrB[1:]...)
		codeA = append(codeA, byte(PUSH2), 0x4e, 0x20, byte(DELEGATECALL), byte(POP), byte(STOP))

		run := func(forceGeneral bool) (int64, uint64, uint64) {
			tvm, sdb := newEnv(t, forceGeneral)
			sdb.CreateAccount(addrA, 2)
			sdb.CreateAccount(addrB, 2)
			sdb.SetCode(addrA, codeA)
			sdb.SetCode(addrB, codeB)
			csA := types.NewContractState(7)
			csA.SetEnergyFactor(6_000)
			_ = sdb.WriteContractState(addrA, csA)
			_, left, err := tvm.Call(tcommon.Address{0x41, 0x01}, addrA, nil, 200_000, 0)
			if err != nil {
				t.Fatalf("A->DELEGATECALL B failed: %v", err)
			}
			return sdb.ReadContractState(addrA).EnergyUsage(), left, tvm.EnergyPenaltyTotal
		}
		fastUsage, fastLeft, fastPen := run(false)
		refUsage, refLeft, refPen := run(true)
		if fastUsage != refUsage || fastLeft != refLeft || fastPen != refPen {
			t.Fatalf("delegatecall revert mismatch: fast=(%d,%d,%d) ref=(%d,%d,%d)",
				fastUsage, fastLeft, fastPen, refUsage, refLeft, refPen)
		}
	})

	t.Run("call_B_succeeds", func(t *testing.T) {
		codeB := []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x02, byte(ADD), byte(POP), byte(STOP)}
		var codeA []byte
		codeA = append(codeA,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x00, byte(PUSH20),
		)
		codeA = append(codeA, addrB[1:]...)
		codeA = append(codeA, byte(PUSH2), 0x4e, 0x20, byte(CALL), byte(POP), byte(STOP))

		run := func(forceGeneral bool) (int64, int64, uint64) {
			tvm, sdb := newEnv(t, forceGeneral)
			sdb.CreateAccount(addrA, 2)
			sdb.CreateAccount(addrB, 2)
			sdb.SetCode(addrA, codeA)
			sdb.SetCode(addrB, codeB)
			csA := types.NewContractState(7)
			csA.SetEnergyFactor(5_000)
			_ = sdb.WriteContractState(addrA, csA)
			csB := types.NewContractState(7)
			csB.SetEnergyFactor(12_000)
			_ = sdb.WriteContractState(addrB, csB)
			_, left, err := tvm.Call(tcommon.Address{0x41, 0x01}, addrA, nil, 200_000, 0)
			if err != nil {
				t.Fatalf("A->CALL B failed: %v", err)
			}
			return sdb.ReadContractState(addrA).EnergyUsage(), sdb.ReadContractState(addrB).EnergyUsage(), left
		}
		fa, fb, fl := run(false)
		ra, rb, rl := run(true)
		if fa != ra || fb != rb || fl != rl {
			t.Fatalf("A->CALL B mismatch: fast=(%d,%d,%d) ref=(%d,%d,%d)", fa, fb, fl, ra, rb, rl)
		}
		if fb != 11 {
			t.Fatalf("B EnergyUsage = %d, want 11", fb)
		}
	})
}

// BenchmarkLeafDynamicEnergyFrameEXEC16 benchmarks leaf frame dynamic-energy
// ContractState reuse (EXEC-16).
func BenchmarkLeafDynamicEnergyFrameEXEC16(b *testing.B) {
	tvmBase, sdb, dp := newTestTVMWithDB(b)
	ReleaseTVM(tvmBase)
	dp.SetAllowDynamicEnergy(true)
	dp.SetCurrentCycleNumber(5)
	dp.SetDynamicEnergyThreshold(1_000_000_000)
	dp.SetDynamicEnergyIncreaseFactor(2_000)
	dp.SetDynamicEnergyMaxFactor(34_000)

	addr := tcommon.Address{0x41, 0xe1}
	sdb.CreateAccount(addr, 2)
	sdb.SetCode(addr, []byte{byte(PUSH1), 0x05, byte(PUSH1), 0x07, byte(ADD), byte(POP), byte(STOP)})
	cs := types.NewContractState(5)
	cs.SetEnergyFactor(12_000)
	_ = sdb.WriteContractState(addr, cs)

	cfg := TVMConfig{DynamicEnergy: true, Constantinople: true, Shanghai: true}
	caller := tcommon.Address{0x41, 0x01}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := sdb.Snapshot()
		tvm := NewTVM(sdb, dp, caller, 60_000_000, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
		if _, _, err := tvm.Call(caller, addr, nil, 100_000, 0); err != nil {
			b.Fatal(err)
		}
		ReleaseTVM(tvm)
		sdb.RevertToSnapshot(snap)
	}
}
