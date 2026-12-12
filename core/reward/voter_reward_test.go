package reward

import (
	"math"
	"math/big"
	"sync/atomic"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
)

func newRewardTestStore(t *testing.T) *state.StateDB {
	t.Helper()
	db := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(db)
	statedb, err := state.New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	return statedb
}

func TestComputeVoterReward_EmptyRange(t *testing.T) {
	store := newRewardTestStore(t)
	dp := state.NewDynamicProperties()

	got := ComputeVoterReward(store, dp, nil, 5, 5)
	if got != 0 {
		t.Fatalf("empty range: got %d, want 0", got)
	}
	got = ComputeVoterReward(store, dp, nil, 5, 3)
	if got != 0 {
		t.Fatalf("reversed range: got %d, want 0", got)
	}
}

func TestComputeVoterReward_OldAlgorithm(t *testing.T) {
	store := newRewardTestStore(t)
	dp := state.NewDynamicProperties()
	// Stay on old algorithm — effective cycle remains MaxInt64.

	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})

	// Cycle 3: witness had 1000 total votes, voter pool = 500.
	_ = store.WriteCycleVote(3, witness.Bytes(), 1000)
	_ = store.WriteCycleReward(3, witness.Bytes(), 500)

	// Voter held 200 of those 1000 votes.
	votes := []VoteEntry{{Witness: witness, Count: 200}}
	got := ComputeVoterReward(store, dp, votes, 3, 4)

	// Expected: 200/1000 * 500 = 100.
	if got != 100 {
		t.Fatalf("old algo reward: got %d, want 100", got)
	}
}

func TestComputeVoterReward_OldAlgorithm_NoVoteSnapshot(t *testing.T) {
	store := newRewardTestStore(t)
	dp := state.NewDynamicProperties()

	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})
	// reward written but no vote snapshot → should skip (REMARK sentinel).
	_ = store.WriteCycleReward(3, witness.Bytes(), 500)

	votes := []VoteEntry{{Witness: witness, Count: 200}}
	got := ComputeVoterReward(store, dp, votes, 3, 4)

	if got != 0 {
		t.Fatalf("missing snapshot should skip: got %d, want 0", got)
	}
}

// TestOldRewardSum_JavaCompoundAssignmentGolden freezes values produced by a
// standalone Java copy of MortgageService.computeReward(cycle, votes) at the
// official GreatVoyage-v4.8.2 source. GreatVoyage-v4.3.0 (2021-08-03) has the
// same per-cycle accumulator at MortgageService.java:185-201 and calls it once
// per old cycle at lines 222-224. Java evaluates
//
//	reward += voteRate * totalReward
//
// by converting the existing per-cycle long reward to double, adding the new
// rounded double product, then narrowing the sum back to long. Its caller adds
// returned cycle rewards as longs and creates a fresh accumulator each cycle.
func TestOldRewardSum_JavaCompoundAssignmentGolden(t *testing.T) {
	type cycleInput struct {
		totalVotes   []int64
		totalRewards []int64
	}
	tests := []struct {
		name       string
		userVotes  []int64
		cycles     []cycleInput
		wantReward int64
	}{
		{
			name:      "one then rounded-below-one in one cycle",
			userVotes: []int64{1, 1},
			cycles: []cycleInput{{
				totalVotes:   []int64{1, 49},
				totalRewards: []int64{1, 49},
			}},
			wantReward: 2,
		},
		{
			name:      "rounded-below-one before one preserves witness order",
			userVotes: []int64{1, 1},
			cycles: []cycleInput{{
				totalVotes:   []int64{49, 1},
				totalRewards: []int64{49, 1},
			}},
			wantReward: 1,
		},
		{
			name:      "cycle boundary resets floating accumulator",
			userVotes: []int64{1, 1},
			cycles: []cycleInput{
				{totalVotes: []int64{1, 0}, totalRewards: []int64{1, 0}},
				{totalVotes: []int64{0, 49}, totalRewards: []int64{0, 49}},
			},
			wantReward: 1,
		},
		{
			name:      "multi-witness rounding repeats per cycle",
			userVotes: []int64{1, 1},
			cycles: []cycleInput{
				{totalVotes: []int64{1, 49}, totalRewards: []int64{1, 49}},
				{totalVotes: []int64{1, 49}, totalRewards: []int64{1, 49}},
			},
			wantReward: 4,
		},
		{
			name:      "integer carry above exact double range",
			userVotes: []int64{9_007_199_254_740_993, 1},
			cycles: []cycleInput{{
				totalVotes:   []int64{1, 1},
				totalRewards: []int64{1, 1},
			}},
			wantReward: 9_007_199_254_740_992,
		},
		{
			name:      "double narrowing saturates within one cycle",
			userVotes: []int64{math.MaxInt64, math.MaxInt64},
			cycles: []cycleInput{{
				totalVotes:   []int64{1, 1},
				totalRewards: []int64{2, 2},
			}},
			wantReward: math.MaxInt64,
		},
		{
			name:      "outer long addition wraps across cycles",
			userVotes: []int64{math.MaxInt64},
			cycles: []cycleInput{
				{totalVotes: []int64{1}, totalRewards: []int64{2}},
				{totalVotes: []int64{1}, totalRewards: []int64{2}},
			},
			wantReward: -2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newRewardTestStore(t)
			votes := make([]VoteEntry, len(tt.userVotes))
			for i, count := range tt.userVotes {
				votes[i] = VoteEntry{
					Witness: tcommon.BytesToAddress([]byte{0x41, byte(i + 1)}),
					Count:   count,
				}
			}
			for cycleIndex, cycle := range tt.cycles {
				cycleNumber := int64(cycleIndex + 1)
				for i := range votes {
					if cycle.totalRewards[i] == 0 {
						continue
					}
					if err := store.WriteCycleVote(cycleNumber, votes[i].Witness.Bytes(), cycle.totalVotes[i]); err != nil {
						t.Fatal(err)
					}
					if err := store.WriteCycleReward(cycleNumber, votes[i].Witness.Bytes(), cycle.totalRewards[i]); err != nil {
						t.Fatal(err)
					}
				}
			}
			if got := oldRewardSum(store, votes, 1, int64(len(tt.cycles)+1)); got != tt.wantReward {
				t.Fatalf("oldRewardSum = %d, want Java golden %d", got, tt.wantReward)
			}
		})
	}
}

func TestComputeVoterReward_NewAlgorithm(t *testing.T) {
	store := newRewardTestStore(t)
	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(0) // new algo from the start

	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})

	// VI[2] = 3 × 10^18, VI[5] = 10 × 10^18 → delta = 7 × 10^18.
	_ = store.WriteWitnessVI(2, witness.Bytes(), new(big.Int).Mul(big.NewInt(3), DecimalOfViReward))
	_ = store.WriteWitnessVI(5, witness.Bytes(), new(big.Int).Mul(big.NewInt(10), DecimalOfViReward))

	// Voter held 50 votes across cycles [3, 6).
	votes := []VoteEntry{{Witness: witness, Count: 50}}
	got := ComputeVoterReward(store, dp, votes, 3, 6)

	// Expected: delta (7e18) × 50 / 10^18 = 350.
	if got != 350 {
		t.Fatalf("new algo reward: got %d, want 350", got)
	}
}

func TestComputeVoterReward_HybridAcrossEffectiveCycle(t *testing.T) {
	store := newRewardTestStore(t)
	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(5)

	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})

	// Old-algo side: cycle 3 and 4 each have 100 votes (voter = 40) and
	// pool of 100 → voter earns 40 per cycle, 80 total.
	for c := int64(3); c < 5; c++ {
		_ = store.WriteCycleVote(c, witness.Bytes(), 100)
		_ = store.WriteCycleReward(c, witness.Bytes(), 100)
	}

	// New-algo side: VI[4] = 0, VI[6] = 2 × 10^18 → delta = 2e18 for [5, 7).
	// voter = 40 → 2e18 × 40 / 1e18 = 80.
	_ = store.WriteWitnessVI(4, witness.Bytes(), new(big.Int))
	_ = store.WriteWitnessVI(6, witness.Bytes(), new(big.Int).Mul(big.NewInt(2), DecimalOfViReward))

	votes := []VoteEntry{{Witness: witness, Count: 40}}
	got := ComputeVoterReward(store, dp, votes, 3, 7)

	// 80 (old) + 80 (new) = 160.
	if got != 160 {
		t.Fatalf("hybrid reward: got %d, want 160", got)
	}
}

// TestComputeVoterReward_OldRewardOpt_TruncationDrift pins divergence #4: with
// allowOldRewardOpt (#79) OFF, go-tron truncates the voter share per cycle
// (java's legacy computeReward); with it ON, java telescopes the cumulative VI
// over the whole old segment and floors ONCE. reward=20/cycle, totalVote=3,
// userVote=1, two old cycles [1,3) (E=3):
//   - opt OFF: floor(20*1/3)=6 per cycle x2 = 12.
//   - opt ON:  viSum = 2*floor(20e18/3)=13333333333333333332; floor(viSum/1e18)=13.
//
// The +1 is the latent reward (balance) fork once #79 activates on Nile/mainnet.
func TestComputeVoterReward_OldRewardOpt_TruncationDrift(t *testing.T) {
	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})
	setup := func() *state.StateDB {
		store := newRewardTestStore(t)
		for c := int64(1); c < 3; c++ {
			_ = store.WriteCycleVote(c, witness.Bytes(), 3)
			_ = store.WriteCycleReward(c, witness.Bytes(), 20)
		}
		return store
	}
	votes := []VoteEntry{{Witness: witness, Count: 1}}

	dpOff := state.NewDynamicProperties()
	dpOff.SetNewRewardAlgorithmEffectiveCycle(3)
	if got := ComputeVoterReward(setup(), dpOff, votes, 1, 3); got != 12 {
		t.Fatalf("opt OFF: got %d, want 12 (legacy per-cycle truncate)", got)
	}

	dpOn := state.NewDynamicProperties()
	dpOn.SetNewRewardAlgorithmEffectiveCycle(3)
	dpOn.SetAllowOldRewardOpt(true)
	if got := ComputeVoterReward(setup(), dpOn, votes, 1, 3); got != 13 {
		t.Fatalf("opt ON: got %d, want 13 (java VI telescoping); +1 vs legacy is the fork", got)
	}
}

// TestComputeVoterReward_OldRewardOpt_ThreeCycleDrift — three old cycles [1,4):
// opt ON viSum = 3*floor(20e18/3)=19999999999999999998 -> floor(/1e18)=19 (one
// floor at the end); legacy floors each cycle -> 6*3 = 18.
func TestComputeVoterReward_OldRewardOpt_ThreeCycleDrift(t *testing.T) {
	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})
	setup := func() *state.StateDB {
		store := newRewardTestStore(t)
		for c := int64(1); c < 4; c++ {
			_ = store.WriteCycleVote(c, witness.Bytes(), 3)
			_ = store.WriteCycleReward(c, witness.Bytes(), 20)
		}
		return store
	}
	votes := []VoteEntry{{Witness: witness, Count: 1}}

	dpOff := state.NewDynamicProperties()
	dpOff.SetNewRewardAlgorithmEffectiveCycle(4)
	if got := ComputeVoterReward(setup(), dpOff, votes, 1, 4); got != 18 {
		t.Fatalf("opt OFF three cycles: got %d, want 18", got)
	}
	dpOn := state.NewDynamicProperties()
	dpOn.SetNewRewardAlgorithmEffectiveCycle(4)
	dpOn.SetAllowOldRewardOpt(true)
	if got := ComputeVoterReward(setup(), dpOn, votes, 1, 4); got != 19 {
		t.Fatalf("opt ON three cycles: got %d, want 19", got)
	}
}

// TestComputeVoterReward_OldRewardOpt_AcrossEffectiveCycle proves the opt old
// segment composes with the unchanged new (stored-VI) segment across E. E=3,
// voter span [1,5): old [1,3) telescopes to 13 (vs legacy 12); new [3,5) reads
// stored VI[2]=0,VI[4]=7e18 -> 7. opt total = 20 (legacy would be 19), and the
// per-segment floors stay separate exactly as java does.
func TestComputeVoterReward_OldRewardOpt_AcrossEffectiveCycle(t *testing.T) {
	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})
	store := newRewardTestStore(t)
	for c := int64(1); c < 3; c++ {
		_ = store.WriteCycleVote(c, witness.Bytes(), 3)
		_ = store.WriteCycleReward(c, witness.Bytes(), 20)
	}
	_ = store.WriteWitnessVI(2, witness.Bytes(), new(big.Int))
	_ = store.WriteWitnessVI(4, witness.Bytes(), new(big.Int).Mul(big.NewInt(7), DecimalOfViReward))

	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(3)
	dp.SetAllowOldRewardOpt(true)

	votes := []VoteEntry{{Witness: witness, Count: 1}}
	if got := ComputeVoterReward(store, dp, votes, 1, 5); got != 20 {
		t.Fatalf("opt across E: got %d, want 20 (13 telescoped old + 7 new)", got)
	}
}

// TestComputeVoterRewardTVM_NoOldCycleSplit pins the Nile 34,621,401 fix: the TVM
// reward path (rewardBalance precompile 0x05 + WITHDRAWREWARD 0xD9) must mirror
// java VoteRewardUtil.computeReward — a PURE VI difference with NO old-cycle
// pro-rata — whereas the actuator/block path (ComputeVoterReward, java
// MortgageService.computeReward) DOES include the old segment. For a pre-fork
// voter both are reachable; go previously reused the split version on the TVM
// path, over-counting the reward by the old-cycle term and inflating any contract
// (e.g. a staked-TRX market) that reads the reward → a liquidate solvency check
// wrongly passed (REVERT "liquidate condition not met") where java liquidated.
func TestComputeVoterRewardTVM_NoOldCycleSplit(t *testing.T) {
	store := newRewardTestStore(t)
	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(5)
	witness := tcommon.BytesToAddress([]byte{0x41, 0x01})

	// Old cycles 3,4: 100 votes each, voter 40, pool 100 → 40/cycle → 80 old total.
	for c := int64(3); c < 5; c++ {
		_ = store.WriteCycleVote(c, witness.Bytes(), 100)
		_ = store.WriteCycleReward(c, witness.Bytes(), 100)
	}
	// New side: VI[2]=unwritten(0), VI[6]=2e18 → delta 2e18, voter 40 → 80.
	_ = store.WriteWitnessVI(6, witness.Bytes(), new(big.Int).Mul(big.NewInt(2), DecimalOfViReward))

	votes := []VoteEntry{{Witness: witness, Count: 40}}

	// Actuator/native path: old (80) + new VI[3..7) (VI[6]-VI[4]=2e18 → 80) = 160.
	if got := ComputeVoterReward(store, dp, votes, 3, 7); got != 160 {
		t.Fatalf("actuator (split) reward: got %d, want 160 (80 old + 80 new)", got)
	}
	// TVM path: pure VI over [3,7) = VI[6]-VI[2] = 2e18-0 → 80. NO old-cycle term.
	if got := ComputeVoterRewardTVM(store, votes, 3, 7); got != 80 {
		t.Fatalf("TVM (no-split) reward: got %d, want 80 (pure VI, no old pro-rata)", got)
	}
}

func TestComputeVoterReward_MultipleWitnesses(t *testing.T) {
	store := newRewardTestStore(t)
	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(0)

	w1 := tcommon.BytesToAddress([]byte{0x41, 0x01})
	w2 := tcommon.BytesToAddress([]byte{0x41, 0x02})

	_ = store.WriteWitnessVI(0, w1.Bytes(), new(big.Int))
	_ = store.WriteWitnessVI(2, w1.Bytes(), new(big.Int).Mul(big.NewInt(4), DecimalOfViReward))
	_ = store.WriteWitnessVI(0, w2.Bytes(), new(big.Int))
	_ = store.WriteWitnessVI(2, w2.Bytes(), new(big.Int).Mul(big.NewInt(6), DecimalOfViReward))

	votes := []VoteEntry{
		{Witness: w1, Count: 10},
		{Witness: w2, Count: 20},
	}
	got := ComputeVoterReward(store, dp, votes, 1, 3)

	// w1: 4e18 × 10 / 1e18 = 40; w2: 6e18 × 20 / 1e18 = 120. Total 160.
	if got != 160 {
		t.Fatalf("multi-witness: got %d, want 160", got)
	}
}

type countingSnapshotReader struct {
	rewardCalls int
	voteCalls   int
	rewards     map[int64]int64
	votes       map[int64]int64
}

func (c *countingSnapshotReader) ReadCycleReward(cycle int64, _ []byte) int64 {
	c.rewardCalls++
	return c.rewards[cycle]
}

func (c *countingSnapshotReader) ReadCycleVote(cycle int64, _ []byte) int64 {
	c.voteCalls++
	return c.votes[cycle]
}

func (c *countingSnapshotReader) ReadWitnessVI(_ int64, _ []byte) *big.Int {
	return new(big.Int)
}

func TestOldRewardSumOptSkipsVoteReadWhenRewardZero(t *testing.T) {
	reader := &countingSnapshotReader{
		rewards: map[int64]int64{1: 0, 2: 500, 3: 0, 4: 0},
		votes:   map[int64]int64{1: 100, 2: 1000, 3: 100, 4: 100},
	}
	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(10)
	dp.SetAllowOldRewardOpt(true)
	witness := tcommon.BytesToAddress([]byte{0x41, 0x05})
	got := ComputeVoterReward(reader, dp, []VoteEntry{{Witness: witness, Count: 200}}, 1, 5)
	if got != 100 {
		t.Fatalf("got %d, want 100", got)
	}
	if reader.rewardCalls != 4 {
		t.Fatalf("rewardCalls = %d, want 4", reader.rewardCalls)
	}
	if reader.voteCalls != 1 {
		t.Fatalf("voteCalls = %d, want 1 (only non-zero reward cycle)", reader.voteCalls)
	}
}

func BenchmarkOldRewardSumOpt(b *testing.B) {
	const cycles = 1000
	db := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(db)
	seed, err := state.New(tcommon.Hash{}, sdb)
	if err != nil {
		b.Fatal(err)
	}
	witness := tcommon.BytesToAddress([]byte{0x41, 0x07})
	for cycle := int64(1); cycle <= cycles; cycle++ {
		if cycle%5 != 0 {
			_ = seed.WriteCycleReward(cycle, witness.Bytes(), 1_000_000+cycle)
			_ = seed.WriteCycleVote(cycle, witness.Bytes(), 10_000_000+cycle)
		}
	}
	root, err := seed.Commit()
	if err != nil {
		b.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(cycles + 10)
	dp.SetAllowOldRewardOpt(true)
	dp.SetCurrentCycleNumber(cycles + 20)
	votes := []VoteEntry{{Witness: witness, Count: 50_000}}

	uncached, err := state.New(root, sdb)
	if err != nil {
		b.Fatal(err)
	}
	cached, err := state.New(root, sdb)
	if err != nil {
		b.Fatal(err)
	}
	cached.SetOldRewardVICache(state.NewOldRewardVICache())
	// Warm the cache before benchmarking steady-state hits.
	want := ComputeVoterReward(cached, dp, votes, 1, cycles+1)

	b.Run("uncached_1000_cycles", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if got := ComputeVoterReward(uncached, dp, votes, 1, cycles+1); got != want {
				b.Fatalf("got %d want %d", got, want)
			}
		}
	})
	b.Run("cached_1000_cycles", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if got := ComputeVoterReward(cached, dp, votes, 1, cycles+1); got != want {
				b.Fatalf("got %d want %d", got, want)
			}
		}
	})
}

type countingRewardDiskDB struct {
	ethdb.Database
	gets atomic.Int64
}

func (d *countingRewardDiskDB) Get(key []byte) ([]byte, error) {
	d.gets.Add(1)
	return d.Database.Get(key)
}

func TestOldRewardSumSplitsSettledPrefixAndUncachedTail(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	seedDB := state.NewDatabase(disk)
	seed, err := state.New(tcommon.Hash{}, seedDB)
	if err != nil {
		t.Fatal(err)
	}
	w1 := tcommon.BytesToAddress([]byte{0x41, 0x21})
	w2 := tcommon.BytesToAddress([]byte{0x41, 0x22})
	const currentCycle = int64(20)
	for c := int64(1); c < currentCycle; c++ {
		_ = seed.WriteCycleReward(c, w1.Bytes(), 1_000_003+c*17)
		_ = seed.WriteCycleVote(c, w1.Bytes(), 7_000_009+c*3)
		if c%3 != 0 {
			_ = seed.WriteCycleReward(c, w2.Bytes(), 500_001+c*29)
			_ = seed.WriteCycleVote(c, w2.Bytes(), 3_000_007+c*11)
		}
	}
	root, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}

	counted := &countingRewardDiskDB{Database: disk}
	sdb := state.NewDatabase(counted)
	uncached, err := state.New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cached, err := state.New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cached.SetOldRewardVICache(state.NewOldRewardVICache())

	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(100) // pre-new-algorithm, pre-#79 (like #35M)
	dp.SetAllowOldRewardOpt(false)
	dp.SetCurrentCycleNumber(currentCycle)
	votes := []VoteEntry{
		{Witness: w1, Count: 123_456},
		{Witness: w2, Count: 654_321},
	}

	// Exact #35M condition: end == currentCycle! Prefix [1, 19) is cached, tail [19, 20) read directly.
	want := ComputeVoterReward(uncached, dp, votes, 1, currentCycle)
	got1 := ComputeVoterReward(cached, dp, votes, 1, currentCycle)
	if got1 != want {
		t.Fatalf("first cached ComputeVoterReward = %d, want %d", got1, want)
	}

	// Second call over [1, currentCycle): only tail cycle 19 (2 witnesses * 2 reads = 4 reads) hits disk!
	before := counted.gets.Load()
	got2 := ComputeVoterReward(cached, dp, votes, 1, currentCycle)
	after := counted.gets.Load()
	if got2 != want {
		t.Fatalf("second cached ComputeVoterReward = %d, want %d", got2, want)
	}
	// Each uncached witness reads reward+vote (2 reads); allow up to 6 for account-meta/tail overhead,
	// whereas uncached [1, 20) would read 19 cycles * ~4 = ~70+ rows.
	if delta := after - before; delta > 6 {
		t.Fatalf("expected only tail cycle 19 disk reads (<=6), got %d reads", delta)
	}
}

func TestViDifferenceRewardUsesSettledWitnessVICache(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	seedDB := state.NewDatabase(disk)
	seed, err := state.New(tcommon.Hash{}, seedDB)
	if err != nil {
		t.Fatal(err)
	}
	w1 := tcommon.BytesToAddress([]byte{0x41, 0x31})
	_ = seed.WriteWitnessVI(4, w1.Bytes(), new(big.Int).Mul(big.NewInt(2), DecimalOfViReward))
	_ = seed.WriteWitnessVI(9, w1.Bytes(), new(big.Int).Mul(big.NewInt(11), DecimalOfViReward))
	_ = seed.WriteWitnessVI(11, w1.Bytes(), new(big.Int).Mul(big.NewInt(15), DecimalOfViReward))
	root, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}

	counted := &countingRewardDiskDB{Database: disk}
	sdb := state.NewDatabase(counted)
	uncached, err := state.New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cached, err := state.New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cached.SetOldRewardVICache(state.NewOldRewardVICache())

	dp := state.NewDynamicProperties()
	dp.SetNewRewardAlgorithmEffectiveCycle(1)
	dp.SetCurrentCycleNumber(12)
	votes := []VoteEntry{{Witness: w1, Count: 100}}

	// Both begin-1=4 and end-1=9 are deeply settled (<= currentCycle-2 = 10): 0 disk reads on repeat.
	wantSettled := ComputeVoterReward(uncached, dp, votes, 5, 10)
	if got := ComputeVoterReward(cached, dp, votes, 5, 10); got != wantSettled {
		t.Fatalf("settled VI reward = %d, want %d", got, wantSettled)
	}
	before := counted.gets.Load()
	if got := ComputeVoterReward(cached, dp, votes, 5, 10); got != wantSettled {
		t.Fatalf("repeat settled VI reward = %d, want %d", got, wantSettled)
	}
	if after := counted.gets.Load(); after != before {
		t.Fatalf("settled VI repeat hit disk: before=%d after=%d", before, after)
	}

	// end == currentCycle (end-1 = 11 == currentCycle-1): begin-1=4 hits cache, end-1=11 reads directly.
	wantLive := ComputeVoterReward(uncached, dp, votes, 5, 12)
	if got := ComputeVoterReward(cached, dp, votes, 5, 12); got != wantLive {
		t.Fatalf("live-tail VI reward = %d, want %d", got, wantLive)
	}
}
