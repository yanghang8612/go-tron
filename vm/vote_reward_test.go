package vm

import (
	"encoding/binary"
	"errors"
	"math/big"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/reward"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func newVoteRewardTVM(t *testing.T) (*TVM, *state.StateDB, *state.DynamicProperties) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	statedb, err := state.New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.SetCurrentCycleNumber(10)
	dp.SetNewRewardAlgorithmEffectiveCycle(0)
	statedb.SetDynamicProperties(dp)
	tvm := NewTVM(statedb, dp, tcommon.Address{}, 1, 123456, tcommon.Address{}, 1, TVMConfig{Vote: true})
	tvm.SetDB(diskdb)
	return tvm, statedb, dp
}

func voteRewardAddr(last byte) tcommon.Address {
	var addr tcommon.Address
	addr[0] = 0x41
	addr[20] = last
	return addr
}

func seedPendingTVMReward(statedb *state.StateDB, tvm *TVM, voter, witness tcommon.Address, votes, allowance int64) {
	statedb.CreateAccount(voter, corepb.AccountType_Normal)
	statedb.SetAllowance(voter, allowance)
	statedb.SetVotes(voter, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: votes}})
	_ = statedb.WriteBeginCycle(voter.Bytes(), 1)
	_ = statedb.WriteWitnessVI(0, witness.Bytes(), new(big.Int))
	_ = statedb.WriteWitnessVI(9, witness.Bytes(), reward.DecimalOfViReward)
}

func int64FromWord(out []byte) int64 {
	if len(out) != 32 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(out[24:]))
}

// TestRewardBalancePrecompile_NoOldCycleSplit pins the Nile 34,621,401 fix at the
// precompile level: rewardBalance (0x05, via tvmQueryReward) must use the no-split
// TVM reward (java VoteRewardUtil.computeReward = pure VI difference), NOT the
// split actuator reward (java MortgageService). A pre-fork voter's old-cycle
// CycleReward/CycleVote snapshots must be EXCLUDED from the TVM read. With the
// pre-fix split reuse, this account would read 790; the correct no-split value is
// the pure VI difference 300.
func TestRewardBalancePrecompile_NoOldCycleSplit(t *testing.T) {
	tvm, statedb, dp := newVoteRewardTVM(t) // currentCycle = 10
	dp.SetNewRewardAlgorithmEffectiveCycle(8)
	caller := voteRewardAddr(0x11)
	witness := voteRewardAddr(0x12)
	statedb.CreateAccount(caller, corepb.AccountType_Normal)
	statedb.SetAllowance(caller, 0)
	statedb.SetVotes(caller, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: 100}})
	_ = statedb.WriteBeginCycle(caller.Bytes(), 1)

	// Pure-VI term over [1,10): VI[9]-VI[0] = 3e18 → 3e18*100/1e18 = 300.
	_ = statedb.WriteWitnessVI(0, witness.Bytes(), new(big.Int))
	_ = statedb.WriteWitnessVI(9, witness.Bytes(), new(big.Int).Mul(big.NewInt(3), reward.DecimalOfViReward))
	// Old-cycle snapshots [1,8) that the SPLIT path would add (7×70=490) but the
	// TVM no-split path must ignore.
	for c := int64(1); c < 8; c++ {
		_ = statedb.WriteCycleVote(c, witness.Bytes(), 1000)
		_ = statedb.WriteCycleReward(c, witness.Bytes(), 700)
	}

	out, _, err := (&rewardBalance{}).Run(tvm, caller, nil, 500)
	if err != nil {
		t.Fatalf("rewardBalance error: %v", err)
	}
	if got := int64FromWord(out); got != 300 {
		t.Fatalf("rewardBalance = %d, want 300 (pure VI, no old-cycle split; pre-fix split reuse would give 790)", got)
	}
}

func TestRewardBalancePrecompileQueriesCallerReward(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t)
	caller := voteRewardAddr(0x01)
	witness := voteRewardAddr(0x02)
	other := voteRewardAddr(0x03)
	seedPendingTVMReward(statedb, tvm, caller, witness, 100, 50)
	statedb.CreateAccount(other, corepb.AccountType_Normal)

	out, cost, err := (&rewardBalance{}).Run(tvm, caller, []byte("ignored"), 500)
	if err != nil {
		t.Fatalf("rewardBalance error: %v", err)
	}
	if cost != 500 {
		t.Fatalf("cost: got %d, want 500", cost)
	}
	if got := int64FromWord(out); got != 150 {
		t.Fatalf("reward balance: got %d, want 150", got)
	}
	if got := statedb.GetAllowance(caller); got != 50 {
		t.Fatalf("query mutated allowance: got %d, want 50", got)
	}
	if got := statedb.ReadBeginCycle(caller.Bytes()); got != 1 {
		t.Fatalf("query mutated begin cycle: got %d, want 1", got)
	}
}

func TestWithdrawRewardOpcodeSettlesPendingReward(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t)
	caller := voteRewardAddr(0x11)
	witness := voteRewardAddr(0x12)
	seedPendingTVMReward(statedb, tvm, caller, witness, 100, 50)
	statedb.AddBalance(caller, 1000)

	stack := newStack()
	contract := NewContract(caller, caller, 0, 100000)
	if _, err := opWithdrawReward(nil, tvm.interpreter, contract, nil, stack); err != nil {
		t.Fatalf("withdrawReward opcode error: %v", err)
	}
	gotWord := stack.pop()
	if got := gotWord.Uint64(); got != 150 {
		t.Fatalf("withdraw amount: got %d, want 150", got)
	}
	if got := statedb.GetBalance(caller); got != 1150 {
		t.Fatalf("balance: got %d, want 1150", got)
	}
	if got := statedb.GetAllowance(caller); got != 0 {
		t.Fatalf("allowance: got %d, want 0", got)
	}
	if got := statedb.GetLatestWithdrawTime(caller); got != 123000 {
		t.Fatalf("latest withdraw: got %d, want 123000", got)
	}
	if got := statedb.ReadBeginCycle(caller.Bytes()); got != 10 {
		t.Fatalf("begin cycle: got %d, want 10", got)
	}
}

func TestVoteWitnessOpcodeUsesJavaArrayLayoutAndSettlesReward(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t)
	caller := voteRewardAddr(0x21)
	oldWitness := voteRewardAddr(0x22)
	newWitness := voteRewardAddr(0x23)
	seedPendingTVMReward(statedb, tvm, caller, oldWitness, 5, 0)
	statedb.FreezeV1Bandwidth(caller, 10*tvmTRXPrecision, tvm.Timestamp+1)
	statedb.PutWitness(newWitness, "new")

	mem := newMemory()
	mem.set32(0, uint256.NewInt(1))
	witnessWord := make([]byte, 32)
	copy(witnessWord[12:], newWitness[1:])
	mem.set(32, 32, witnessWord)
	mem.set32(64, uint256.NewInt(1))
	mem.set32(96, uint256.NewInt(7))

	stack := newStack()
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(1))
	stack.push(uint256.NewInt(64))
	stack.push(uint256.NewInt(1))
	contract := NewContract(caller, caller, 0, 100000)

	if _, err := opVoteWitness(nil, tvm.interpreter, contract, mem, stack); err != nil {
		t.Fatalf("voteWitness opcode error: %v", err)
	}
	gotWord := stack.pop()
	if got := gotWord.Uint64(); got != 1 {
		t.Fatalf("voteWitness result: got %d, want 1", got)
	}
	if got := statedb.GetAllowance(caller); got != 5 {
		t.Fatalf("settled allowance: got %d, want 5", got)
	}
	votes := statedb.GetVotes(caller)
	if len(votes) != 1 || tcommon.BytesToAddress(votes[0].VoteAddress) != newWitness || votes[0].VoteCount != 7 {
		t.Fatalf("account votes: got %+v, want one vote for new witness count 7", votes)
	}
	pending := statedb.ReadVotes(caller)
	if pending == nil || len(pending.OldVotes) != 1 || len(pending.NewVotes) != 1 {
		t.Fatalf("pending votes not written correctly: %+v", pending)
	}
	if tcommon.BytesToAddress(pending.OldVotes[0].VoteAddress) != oldWitness || pending.OldVotes[0].VoteCount != 5 {
		t.Fatalf("old pending votes: got %+v", pending.OldVotes)
	}
	if tcommon.BytesToAddress(pending.NewVotes[0].VoteAddress) != newWitness || pending.NewVotes[0].VoteCount != 7 {
		t.Fatalf("new pending votes: got %+v", pending.NewVotes)
	}
}

func TestVoteWitnessOpcodeAllowsEmptyVoteListToClearVotes(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t)
	caller := voteRewardAddr(0x31)
	oldWitness := voteRewardAddr(0x32)
	seedPendingTVMReward(statedb, tvm, caller, oldWitness, 5, 0)

	mem := newMemory()
	mem.set32(0, uint256.NewInt(0))
	mem.set32(32, uint256.NewInt(0))

	stack := newStack()
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(32))
	stack.push(uint256.NewInt(0))
	contract := NewContract(caller, caller, 0, 100000)

	if _, err := opVoteWitness(nil, tvm.interpreter, contract, mem, stack); err != nil {
		t.Fatalf("voteWitness opcode error: %v", err)
	}
	gotWord := stack.pop()
	if got := gotWord.Uint64(); got != 1 {
		t.Fatalf("voteWitness result: got %d, want 1", got)
	}
	if votes := statedb.GetVotes(caller); len(votes) != 0 {
		t.Fatalf("votes should be cleared, got %+v", votes)
	}
	pending := statedb.ReadVotes(caller)
	if pending == nil || len(pending.OldVotes) != 1 || len(pending.NewVotes) != 0 {
		t.Fatalf("pending empty vote update not written correctly: %+v", pending)
	}
}

// TestVoteWitnessOpcodeOutOfBoundsLengthWordReadsZero locks the Nile block
// 47,612,095 parity fix (tx 686f2a89…e5e5c). java Program.voteWitness reads each
// array length word via memoryLoad(offset), whose Memory.read() zero-EXTENDS
// memory to cover [offset, offset+32) before reading (Memory.java:36) — so a
// length word past the currently-allocated region reads 0, NOT a sentinel. The
// on-chain tx passes witnessCount == amountCount == 0 with both offsets at
// 0x2fffe1 (offset+32 = 3 MiB + 1, one byte past the base-era memory). In the
// base energy era (#81 allowEnergyAdjustment OFF) getVoteWitnessCost charges no
// dynamic-array length word, so memory is never pre-resized; java still reads
// 0 == 0 for both length words and the empty vote succeeds (pushes 1, SUCCESS).
// gtron previously returned a -1 sentinel from memoryArrayLengthSafe for the
// out-of-bounds word, threw errVoteWitnessMemoryLength → spendAll + UNKNOWN, and
// stalled the sync (expected SUCCESS actual UNKNOWN).
func TestVoteWitnessOpcodeOutOfBoundsLengthWordReadsZero(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t) // default config: base era, EnergyAdjustment OFF
	caller := voteRewardAddr(0x44)
	seedPendingTVMReward(statedb, tvm, caller, voteRewardAddr(0x45), 5, 0)

	mem := newMemory()
	mem.set32(0x40, uint256.NewInt(0x80)) // solidity free-pointer init; mem.len() == 0x60
	const offset = 0x2fffe1               // Nile 47,612,095 probe: offset+32 = 3 MiB + 1, past mem

	stack := newStack()
	stack.push(uint256.NewInt(offset)) // witnessArrayOffset
	stack.push(uint256.NewInt(0))      // witnessArrayLength
	stack.push(uint256.NewInt(offset)) // amountArrayOffset
	stack.push(uint256.NewInt(0))      // amountArrayLength
	contract := NewContract(caller, caller, 0, 100000)

	if _, err := opVoteWitness(nil, tvm.interpreter, contract, mem, stack); err != nil {
		t.Fatalf("out-of-bounds zero-length vote: got err %v, want success (java reads 0 from extended memory)", err)
	}
	gotWord := stack.pop()
	if got := gotWord.Uint64(); got != 1 {
		t.Fatalf("voteWitness result: got %d, want 1", got)
	}
}

func TestVoteWitnessOpcodeMemoryEnergyCostFollowsJavaForks(t *testing.T) {
	tvm, _, _ := newVoteRewardTVM(t)
	caller := voteRewardAddr(0x41)

	run := func(cfg TVMConfig, energy uint64) error {
		tvm.interpreter.tvmConfig = cfg
		mem := newMemory()
		stack := newStack()
		stack.push(uint256.NewInt(0))
		stack.push(uint256.NewInt(0))
		stack.push(uint256.NewInt(32))
		stack.push(uint256.NewInt(0))
		contract := NewContract(caller, caller, 0, energy)
		_, err := opVoteWitness(nil, tvm.interpreter, contract, mem, stack)
		return err
	}

	// opVoteWitness charges the 30000 VOTE_WITNESS base itself (after the memory
	// OOM guard, mirroring java getVoteWitnessCost = VOTE_WITNESS + calcMemEnergy),
	// so each run is funded with exactly the base: the only thing that tips it into
	// OUT_OF_ENERGY is the per-fork memory length-word charge on top.
	if err := run(TVMConfig{Vote: true}, EnergyVoteWitness); err != nil {
		// base era charges no dynamic-array length word, so the zero-length vote
		// fits in the base alone: the length words read 0 from java's zero-extended
		// memory (Program.java:2277), matching count 0 with no throw.
		t.Fatalf("base era should not charge dynamic-array length word, got %v", err)
	}
	if err := run(TVMConfig{Vote: true, EnergyAdjustment: true}, EnergyVoteWitness); err != ErrOutOfEnergy {
		t.Fatalf("energy-adjusted zero-length arrays should charge 64 bytes of memory atop the base, got %v", err)
	}
	if err := run(TVMConfig{Vote: true, Osaka: true}, EnergyVoteWitness); err != ErrOutOfEnergy {
		t.Fatalf("Osaka zero-length arrays should charge 64 bytes of memory atop the base, got %v", err)
	}
}

func TestVoteWitnessOpcodeMemoryLimit(t *testing.T) {
	tvm, _, _ := newVoteRewardTVM(t)
	caller := voteRewardAddr(0x42)
	tvm.interpreter.tvmConfig = TVMConfig{Vote: true, EnergyAdjustment: true}

	mem := newMemory()
	stack := newStack()
	stack.push(uint256.NewInt(3*1024*1024 - 31))
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	contract := NewContract(caller, caller, 0, 100_000_000)

	_, err := opVoteWitness(nil, tvm.interpreter, contract, mem, stack)
	if !errors.Is(err, ErrOutOfMemory) {
		t.Fatalf("voteWitness memory limit error: got %v, want ErrOutOfMemory", err)
	}
	want := "Out of Memory when 'VOTEWITNESS' operation executing"
	if got := err.Error(); got != want {
		t.Fatalf("error message: got %q, want %q", got, want)
	}
}

func TestVoteWitnessOpcodeExpandsMemoryAtLimit(t *testing.T) {
	tvm, _, _ := newVoteRewardTVM(t)
	caller := voteRewardAddr(0x43)
	tvm.interpreter.tvmConfig = TVMConfig{Vote: true, EnergyAdjustment: true}

	mem := newMemory()
	stack := newStack()
	stack.push(uint256.NewInt(tvmMemoryLimit - 32))
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	contract := NewContract(caller, caller, 0, 100_000_000)

	_, err := opVoteWitness(nil, tvm.interpreter, contract, mem, stack)
	if err != nil {
		t.Fatalf("voteWitness at memory limit: %v", err)
	}
	result := stack.pop()
	if got := result.Uint64(); got != 1 {
		t.Fatalf("voteWitness result: got %d, want 1", got)
	}
	if got := mem.len(); got != int(tvmMemoryLimit) {
		t.Fatalf("memory size: got %d, want %d", got, tvmMemoryLimit)
	}
	// opVoteWitness now charges the 30000 VOTE_WITNESS base in-handler (after the
	// OOM guard) plus the memory-expansion delta.
	wantEnergy := uint64(100_000_000) - EnergyVoteWitness - memoryEnergyCost(tvmMemoryLimit)
	if got := contract.Energy; got != wantEnergy {
		t.Fatalf("remaining energy: got %d, want %d", got, wantEnergy)
	}
}

// TestSelfDestructCancelsVotes locks java-tron Program.withdrawRewardAndCancelVote:
// when a voting contract self-destructs under allow_tvm_vote, its votes must be
// cancelled — a pending VotesStore record with empty NewVotes so the next
// maintenance fold subtracts them from the witnesses — and its allowance rolled
// into balance. Without this the witness vote tally drifts above the voter sum
// (the Nile 21,210,788 stall: witness 41a3ee67 tally = voter-sum + 1).
func TestSelfDestructCancelsVotes(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t)
	contract := voteRewardAddr(0x11)
	witness := voteRewardAddr(0x12)
	statedb.CreateAccount(contract, corepb.AccountType_Contract)
	statedb.AddBalance(contract, 100)
	statedb.SetAllowance(contract, 5)
	statedb.SetVotes(contract, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: 7}})
	// beginCycle > currentCycle (10) -> tvmWithdrawReward returns early (no reward math).
	_ = statedb.WriteBeginCycle(contract.Bytes(), 11)

	if err := tvmWithdrawRewardAndCancelVote(tvm, contract); err != nil {
		t.Fatalf("withdrawRewardAndCancelVote: %v", err)
	}

	if got := statedb.GetLatestWithdrawTime(contract); got != 123000 {
		t.Fatalf("suicide latest withdraw: got %d, want 123000", got)
	}
	if vs := statedb.GetVotes(contract); len(vs) != 0 {
		t.Fatalf("persistent votes not cleared on suicide: %v", vs)
	}
	rec := statedb.ReadVotes(contract)
	if rec == nil {
		t.Fatal("expected a pending vote-cancellation record so the maintenance fold subtracts the votes")
	}
	if len(rec.NewVotes) != 0 {
		t.Fatalf("cancellation record NewVotes must be empty, got %v", rec.NewVotes)
	}
	if len(rec.OldVotes) != 1 || tcommon.BytesToAddress(rec.OldVotes[0].VoteAddress) != witness || rec.OldVotes[0].VoteCount != 7 {
		t.Fatalf("cancellation record OldVotes must be [witness:7], got %v", rec.OldVotes)
	}
	if bal := statedb.GetBalance(contract); bal != 105 {
		t.Fatalf("allowance not rolled into balance: got %d want 105", bal)
	}
	if al := statedb.GetAllowance(contract); al != 0 {
		t.Fatalf("allowance not zeroed: got %d", al)
	}
}

// TestSelfDestructNoVotesNoRecord: a non-voting contract self-destruct must not
// fabricate a pending vote record (which would spuriously move a witness tally).
func TestSelfDestructNoVotesNoRecord(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t)
	contract := voteRewardAddr(0x21)
	statedb.CreateAccount(contract, corepb.AccountType_Contract)
	statedb.AddBalance(contract, 50)
	_ = statedb.WriteBeginCycle(contract.Bytes(), 11)

	if err := tvmWithdrawRewardAndCancelVote(tvm, contract); err != nil {
		t.Fatalf("withdrawRewardAndCancelVote: %v", err)
	}

	if rec := statedb.ReadVotes(contract); rec != nil {
		t.Fatalf("no votes -> no cancellation record, got %v", rec)
	}
}

// TestTvmWithdrawRewardAccountVoteSnapshotPreservesPreSettlementAllowance is the
// regression test for java-tron VoteRewardUtil.withdrawReward parity:
// repository.getAccount returns a detached AccountCapsule while adjustAllowance
// mutates a separate copy, so the account-vote snapshot persisted at endCycle
// must retain the pre-settlement allowance rather than leaking newly paid
// rewards into the historical snapshot.
func TestTvmWithdrawRewardAccountVoteSnapshotPreservesPreSettlementAllowance(t *testing.T) {
	tvm, statedb, _ := newVoteRewardTVM(t) // currentCycle = 10
	voter := voteRewardAddr(0x31)
	witnessSnap := voteRewardAddr(0x32)
	witnessCur := voteRewardAddr(0x33)

	const initialAllowance = int64(50)
	statedb.CreateAccount(voter, corepb.AccountType_Contract)
	statedb.SetAllowance(voter, initialAllowance)
	statedb.SetVotes(voter, []*corepb.Vote{{VoteAddress: witnessCur.Bytes(), VoteCount: 200}})

	// Seed a pending snapshot at beginCycle=4, endCycle=5 (pays 100 from witnessSnap)
	// plus active votes spanning [5, 10) (pays 600 from witnessCur).
	snapRaw, err := proto.Marshal(&corepb.Account{
		Address: voter.Bytes(),
		Votes:   []*corepb.Vote{{VoteAddress: witnessSnap.Bytes(), VoteCount: 100}},
	})
	if err != nil {
		t.Fatalf("marshal seed snapshot: %v", err)
	}
	_ = statedb.WriteBeginCycle(voter.Bytes(), 4)
	_ = statedb.WriteEndCycle(voter.Bytes(), 5)
	_ = statedb.WriteCycleAccountVote(4, voter.Bytes(), snapRaw)
	_ = statedb.WriteWitnessVI(3, witnessSnap.Bytes(), new(big.Int))
	_ = statedb.WriteWitnessVI(4, witnessSnap.Bytes(), reward.DecimalOfViReward)
	_ = statedb.WriteWitnessVI(4, witnessCur.Bytes(), new(big.Int))
	_ = statedb.WriteWitnessVI(9, witnessCur.Bytes(), new(big.Int).Mul(big.NewInt(3), reward.DecimalOfViReward))

	tvmWithdrawReward(tvm, voter)

	// Live account allowance receives 100 (snapshot cycle 4->5) + 600 (cycles 5->10).
	const wantLiveAllowance = initialAllowance + 100 + 600
	if got := statedb.GetAllowance(voter); got != wantLiveAllowance {
		t.Fatalf("live allowance = %d, want %d", got, wantLiveAllowance)
	}

	raw := statedb.ReadCycleAccountVote(10, voter.Bytes())
	if len(raw) == 0 {
		t.Fatal("missing cycle 10 account-vote snapshot")
	}
	var gotSnap corepb.Account
	if err := proto.Unmarshal(raw, &gotSnap); err != nil {
		t.Fatalf("unmarshal cycle 10 account-vote snapshot: %v", err)
	}
	if gotSnap.Allowance != initialAllowance {
		t.Fatalf("account-vote snapshot allowance = %d, want pre-settlement %d", gotSnap.Allowance, initialAllowance)
	}
	if len(gotSnap.Votes) != 1 || tcommon.BytesToAddress(gotSnap.Votes[0].VoteAddress) != witnessCur || gotSnap.Votes[0].VoteCount != 200 {
		t.Fatalf("account-vote snapshot votes = %+v, want [%s:200]", gotSnap.Votes, witnessCur.Hex())
	}
}
