package core

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/params"
)

func TestCycleRewardAccumulatorRollbackRestoresChangedEntries(t *testing.T) {
	addrA := tcommon.BytesToAddress([]byte{1})
	addrB := tcommon.BytesToAddress([]byte{2})
	addrC := tcommon.BytesToAddress([]byte{3})
	acc := &cycleRewardAccumulator{
		cycle: 7,
		rewards: map[tcommon.Address]int64{
			addrA: 10,
			addrB: 20,
		},
	}

	snap := acc.BeginRollback()
	if handled, err := acc.AddCycleReward(7, addrA, 5); err != nil || !handled {
		t.Fatalf("add existing: handled=%v err=%v", handled, err)
	}
	if handled, err := acc.AddCycleReward(7, addrA, 2); err != nil || !handled {
		t.Fatalf("add existing twice: handled=%v err=%v", handled, err)
	}
	if handled, err := acc.AddCycleReward(7, addrB, -20); err != nil || !handled {
		t.Fatalf("delete existing: handled=%v err=%v", handled, err)
	}
	if handled, err := acc.AddCycleReward(7, addrC, 30); err != nil || !handled {
		t.Fatalf("add new: handled=%v err=%v", handled, err)
	}
	acc.Restore(snap)

	if acc.cycle != 7 || len(acc.rewards) != 2 || acc.rewards[addrA] != 10 || acc.rewards[addrB] != 20 {
		t.Fatalf("restored accumulator = cycle %d rewards %v", acc.cycle, acc.rewards)
	}
	if _, ok := acc.rewards[addrC]; ok {
		t.Fatalf("new reward survived rollback: %v", acc.rewards)
	}
}

func TestCycleRewardAccumulatorSnapshotIsIndependentCompactHandoff(t *testing.T) {
	addrA := tcommon.BytesToAddress([]byte{1})
	addrB := tcommon.BytesToAddress([]byte{2})
	acc := &cycleRewardAccumulator{
		cycle: 7,
		rewards: map[tcommon.Address]int64{
			addrA: 10,
			addrB: 20,
		},
	}

	snap := acc.Snapshot()
	acc.rewards[addrA] = 99
	delete(acc.rewards, addrB)
	db := ethrawdb.NewMemoryDatabase()
	if err := snap.Write(db); err != nil {
		t.Fatal(err)
	}
	cycle, rewards, ok, err := rawdb.ReadCycleRewardPending(db)
	if err != nil || !ok || cycle != 7 {
		t.Fatalf("snapshot header: cycle=%d ok=%v err=%v", cycle, ok, err)
	}
	if rewards[addrA] != 10 || rewards[addrB] != 20 {
		t.Fatalf("snapshot rewards = %v, want original values", rewards)
	}
}

var benchmarkCycleRewardSnapshot cycleRewardAccumulatorSnapshot

func TestCycleRewardAccumulatorSnapshotAllocatesOneCompactSlice(t *testing.T) {
	acc := &cycleRewardAccumulator{cycle: 7, rewards: make(map[tcommon.Address]int64, 27)}
	for i := 0; i < 27; i++ {
		acc.rewards[tcommon.BytesToAddress([]byte{byte(i + 1)})] = int64(i + 1)
	}
	allocs := testing.AllocsPerRun(100, func() {
		benchmarkCycleRewardSnapshot = acc.Snapshot()
	})
	if allocs != 1 {
		t.Fatalf("compact snapshot allocations = %v, want 1 entry slice", allocs)
	}
}

func TestCycleRewardAccumulatorRollbackCommitKeepsChanges(t *testing.T) {
	addr := tcommon.BytesToAddress([]byte{1})
	acc := &cycleRewardAccumulator{cycle: 7, rewards: map[tcommon.Address]int64{addr: 10}}

	snap := acc.BeginRollback()
	if handled, err := acc.AddCycleReward(7, addr, 5); err != nil || !handled {
		t.Fatalf("add: handled=%v err=%v", handled, err)
	}
	acc.CommitRollback(snap)

	if acc.cycle != 7 || acc.rewards[addr] != 15 {
		t.Fatalf("committed accumulator = cycle %d rewards %v", acc.cycle, acc.rewards)
	}
}

func TestCycleRewardAccumulatorRollbackScopeReusesJournal(t *testing.T) {
	addr := tcommon.BytesToAddress([]byte{1})
	acc := &cycleRewardAccumulator{cycle: 7, rewards: map[tcommon.Address]int64{addr: 10}}

	// Warm the one-entry journal capacity. Successful historical sync blocks
	// reuse it instead of allocating a full reward-map snapshot.
	snap := acc.BeginRollback()
	_, _ = acc.AddCycleReward(7, addr, 1)
	acc.Restore(snap)

	allocs := testing.AllocsPerRun(100, func() {
		snap := acc.BeginRollback()
		_, _ = acc.AddCycleReward(7, addr, 1)
		acc.Restore(snap)
	})
	if allocs != 0 {
		t.Fatalf("rollback scope allocations = %v, want 0", allocs)
	}
	if acc.rewards[addr] != 10 {
		t.Fatalf("reward after repeated rollback = %d, want 10", acc.rewards[addr])
	}
}

// TestCycleRewardAccumulator_SliceUniqueAndRollbackParity verifies CHAIN-24:
//  1. AddCycleRewardSliceUnique matches AddCycleRewards bit-for-bit, including
//     when the block producer already appeared in payBlockReward before the
//     127-witness standby batch.
//  2. Rollback restores exact pre-block balances with zero duplicate journal entries.
//  3. payStandbyWitnessWithSetAndSink performs 0 heap map allocations per block.
func TestCycleRewardAccumulator_SliceUniqueAndRollbackParity(t *testing.T) {
	const standbyN = params.WitnessStandbyLength
	addrs := make([]tcommon.Address, standbyN)
	for i := range standbyN {
		var a tcommon.Address
		a[0] = 0x41
		a[19] = byte(i >> 8)
		a[20] = byte(i + 1)
		addrs[i] = a
	}

	accMap := &cycleRewardAccumulator{cycle: 42, rewards: make(map[tcommon.Address]int64, standbyN)}
	accSlice := &cycleRewardAccumulator{cycle: 42, rewards: make(map[tcommon.Address]int64, standbyN)}
	for i := range 20 {
		accMap.rewards[addrs[i]] = int64(i+1) * 100
		accSlice.rewards[addrs[i]] = int64(i+1) * 100
	}

	snapMap := accMap.BeginRollback()
	snapSlice := accSlice.BeginRollback()

	// Producer (addrs[0]) gets payBlockReward first, then appears again inside the 127-witness batch.
	_, _ = accMap.AddCycleReward(42, addrs[0], 25_600_000)
	_, _ = accSlice.AddCycleReward(42, addrs[0], 25_600_000)

	deltaMap := make(map[tcommon.Address]int64, standbyN)
	deltaSlice := make([]cycleRewardDelta, standbyN)
	for i := range standbyN {
		amt := int64(100_000 + i*10)
		deltaMap[addrs[i]] = amt
		deltaSlice[i] = cycleRewardDelta{addr: addrs[i], amount: amt}
	}

	if handled, err := accMap.AddCycleRewards(42, deltaMap); err != nil || !handled {
		t.Fatalf("AddCycleRewards: handled=%v err=%v", handled, err)
	}
	if handled, err := accSlice.AddCycleRewardSliceUnique(42, deltaSlice); err != nil || !handled {
		t.Fatalf("AddCycleRewardSliceUnique: handled=%v err=%v", handled, err)
	}

	// Verify exact parity of rewards AND journal deduplication (127 unique journal entries, not 128!).
	if len(accMap.rewards) != standbyN || len(accSlice.rewards) != standbyN {
		t.Fatalf("reward len mismatch: map=%d slice=%d", len(accMap.rewards), len(accSlice.rewards))
	}
	for _, a := range addrs {
		if accMap.rewards[a] != accSlice.rewards[a] {
			t.Fatalf("addr %x mismatch: map=%d slice=%d", a, accMap.rewards[a], accSlice.rewards[a])
		}
	}
	if len(accSlice.rollbackJournal) != standbyN {
		t.Fatalf("rollbackJournal len = %d, want %d (producer must not be double-journaled)", len(accSlice.rollbackJournal), standbyN)
	}

	// Rollback must restore exact initial state on both accumulators.
	accMap.Restore(snapMap)
	accSlice.Restore(snapSlice)
	if len(accSlice.rewards) != 20 || len(accMap.rewards) != 20 {
		t.Fatalf("restored len: map=%d slice=%d, want 20", len(accMap.rewards), len(accSlice.rewards))
	}
	for i := range 20 {
		want := int64(i+1) * 100
		if accSlice.rewards[addrs[i]] != want || accMap.rewards[addrs[i]] != want {
			t.Fatalf("restored[%d]: map=%d slice=%d want=%d", i, accMap.rewards[addrs[i]], accSlice.rewards[addrs[i]], want)
		}
	}

	// Verify payStandbyWitnessWithSetAndSink allocates 0 maps on warmed 127-witness set.
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.Set("change_delegation", 1)
	dp.Set("witness_127_pay_per_block", 160_000_000)
	dp.Set("current_cycle_number", 42)
	set := &standbyWitnessPaySet{
		cycle:        42,
		stateVersion: sdb.StandbyWitnessVersion(),
		witnesses:    make([]standbyWitnessVote, standbyN),
	}
	for i := range standbyN {
		votes := int64(1000 + i)
		set.witnesses[i] = standbyWitnessVote{addr: addrs[i], votes: votes, brokerage: 0}
		set.voteSum += votes
	}
	// Pre-warm accumulator map & rollback journal.
	warmSnap := accSlice.BeginRollback()
	payStandbyWitnessWithSetAndSink(db, sdb, dp, set, accSlice, nil)
	accSlice.Restore(warmSnap)

	if allocs := testing.AllocsPerRun(50, func() {
		s := accSlice.BeginRollback()
		payStandbyWitnessWithSetAndSink(db, sdb, dp, set, accSlice, nil)
		accSlice.Restore(s)
	}); allocs != 0 {
		t.Fatalf("payStandbyWitnessWithSetAndSink allocated %v allocs/op, want 0", allocs)
	}
}

func BenchmarkPayStandbyWitness127(b *testing.B) {
	const standbyN = params.WitnessStandbyLength
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		b.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.Set("change_delegation", 1)
	dp.Set("witness_127_pay_per_block", 160_000_000)
	dp.Set("current_cycle_number", 42)
	set := &standbyWitnessPaySet{
		cycle:        42,
		stateVersion: sdb.StandbyWitnessVersion(),
		witnesses:    make([]standbyWitnessVote, standbyN),
	}
	acc := &cycleRewardAccumulator{cycle: 42, rewards: make(map[tcommon.Address]int64, standbyN)}
	for i := range standbyN {
		var a tcommon.Address
		a[0] = 0x41
		a[20] = byte(i + 1)
		votes := int64(1000 + i)
		set.witnesses[i] = standbyWitnessVote{addr: a, votes: votes, brokerage: 0}
		set.voteSum += votes
		acc.rewards[a] = 1
	}
	// Warm journal backing.
	s := acc.BeginRollback()
	payStandbyWitnessWithSetAndSink(db, sdb, dp, set, acc, nil)
	acc.Restore(s)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := acc.BeginRollback()
		_, _ = acc.AddCycleReward(42, set.witnesses[0].addr, 25_600_000)
		payStandbyWitnessWithSetAndSink(db, sdb, dp, set, acc, nil)
		acc.Restore(snap)
	}
}
