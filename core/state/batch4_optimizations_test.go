package state

import (
	"bytes"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type nonComparableKVReader struct {
	ethdb.KeyValueReader
	tag []byte // makes the struct non-comparable for interface == tests
}

type interfaceWrappingKVReader struct {
	ethdb.KeyValueReader
}

func TestOldRewardVisitPairsBoundaryMultiTxAndInvalidation(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	w1 := tcommon.BytesToAddress([]byte{0x41, 0x11})
	w2 := tcommon.BytesToAddress([]byte{0x41, 0x22})
	voter := tcommon.BytesToAddress([]byte{0x41, 0x33})

	seedDB := NewDatabase(disk)
	seed, err := New(tcommon.Hash{}, seedDB)
	if err != nil {
		t.Fatal(err)
	}
	for cycle := int64(1); cycle <= 6; cycle++ {
		r1 := int64(cycle * 1000)
		if cycle == 3 {
			r1 = 0
		}
		if err := seed.WriteCycleReward(cycle, w1.Bytes(), r1); err != nil {
			t.Fatal(err)
		}
		if err := seed.WriteCycleVote(cycle, w1.Bytes(), 100+cycle); err != nil {
			t.Fatal(err)
		}
		if err := seed.WriteCycleReward(cycle, w2.Bytes(), cycle*500); err != nil {
			t.Fatal(err)
		}
		if cycle != 4 {
			if err := seed.WriteCycleVote(cycle, w2.Bytes(), 200+cycle); err != nil {
				t.Fatal(err)
			}
		}
	}
	root, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}

	countedDisk := &countingRewardKeyValueReader{Database: disk}
	sdb := NewDatabase(countedDisk)
	cached, err := New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cache := NewOldRewardVICache()
	cached.SetOldRewardVICache(cache)

	// Guard: currentCycle <= end must refuse caching (so max cycle end-1 <= currentCycle-2).
	if ok := cached.OldRewardVisitPairs([]tcommon.Address{w1, w2}, 1, 6, 6, func(int64, int, int64, int64) {}); ok {
		t.Fatal("expected refusal when currentCycle == end")
	}

	// Boundary accepted: end == currentCycle-1 (currentCycle=7, end=6 => maxCycle=5 == currentCycle-2).
	type visitRec struct {
		cycle  int64
		wi     int
		reward int64
		vote   int64
	}
	collect := func(witnesses []tcommon.Address, begin, end, cur int64) ([]visitRec, bool) {
		var out []visitRec
		ok := cached.OldRewardVisitPairs(witnesses, begin, end, cur, func(c int64, wi int, r, v int64) {
			out = append(out, visitRec{cycle: c, wi: wi, reward: r, vote: v})
		})
		return out, ok
	}
	// Duplicate witness in slice exercises dedup & index ordering.
	witnesses := []tcommon.Address{w1, w2, w1}
	first, ok := collect(witnesses, 1, 6, 7)
	if !ok {
		t.Fatal("expected OldRewardVisitPairs to succeed at end == currentCycle-1")
	}
	if len(first) != 5*3 {
		t.Fatalf("visit count = %d, want 15", len(first))
	}
	// Verify exact (cycle outer, witnessIdx inner) order and values (including cycle 3 reward=0, cycle 4 w2 RewardRemark).
	idx := 0
	for c := int64(1); c < 6; c++ {
		for wi, w := range witnesses {
			rec := first[idx]
			idx++
			wantR := cached.ReadCycleReward(c, w.Bytes())
			wantV := int64(0)
			if wantR > 0 {
				wantV = cached.ReadCycleVote(c, w.Bytes())
			}
			if rec.cycle != c || rec.wi != wi || rec.reward != wantR || rec.vote != wantV {
				t.Fatalf("visit[%d] = %+v, want cycle=%d wi=%d r=%d v=%d", idx-1, rec, c, wi, wantR, wantV)
			}
		}
	}

	// Second call must hit with 0 disk reads.
	before := countedDisk.gets.Load()
	second, ok := collect(witnesses, 1, 6, 7)
	if !ok || len(second) != len(first) {
		t.Fatalf("repeat call failed: ok=%v len=%d", ok, len(second))
	}
	if after := countedDisk.gets.Load(); after != before {
		t.Fatalf("repeat OldRewardVisitPairs read disk: before=%d after=%d", before, after)
	}

	// Multi-tx same-block critical invariant: dirty voter cursor/snapshot/brokerage
	// rows in kvdomains.SystemReward must NOT force cache bypasses.
	acctBytes, err := proto.Marshal(&corepb.Account{
		Address: voter.Bytes(),
		Votes:   []*corepb.Vote{{VoteAddress: w1.Bytes(), VoteCount: 10}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cached.WriteBeginCycle(voter.Bytes(), 7); err != nil {
		t.Fatal(err)
	}
	if err := cached.WriteEndCycle(voter.Bytes(), 8); err != nil {
		t.Fatal(err)
	}
	if err := cached.WriteCycleAccountVote(7, voter.Bytes(), acctBytes); err != nil {
		t.Fatal(err)
	}
	if err := cached.WriteCycleBrokerage(7, w1.Bytes(), 20); err != nil {
		t.Fatal(err)
	}
	before = countedDisk.gets.Load()
	if _, ok := collect(witnesses, 1, 6, 7); !ok {
		t.Fatal("voter-only SystemReward mutations unexpectedly bypassed OldRewardVisitPairs cache")
	}
	if after := countedDisk.gets.Load(); after != before {
		t.Fatalf("multi-tx voter hit read disk: before=%d after=%d", before, after)
	}

	// Dirty cycle reward mutation MUST bypass AND invalidate cache.
	if err := cached.WriteCycleReward(2, w1.Bytes(), 7777); err != nil {
		t.Fatal(err)
	}
	if _, ok := collect(witnesses, 1, 6, 7); ok {
		t.Fatal("expected cache bypass while cycle reward is dirty")
	}
	newRoot, err := cached.Commit()
	if err != nil {
		t.Fatal(err)
	}
	cached2, err := New(newRoot, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cached2.SetOldRewardVICache(cache)
	var updatedR int64
	if !cached2.OldRewardVisitPairs([]tcommon.Address{w1}, 2, 3, 7, func(_ int64, _ int, r, _ int64) {
		updatedR = r
	}) {
		t.Fatal("expected repopulation after commit")
	}
	if updatedR != 7777 {
		t.Fatalf("repopulated cycle 2 reward = %d, want 7777", updatedR)
	}

	// Raw SetAccountKV on SystemReward cycle reward key must invalidate cache.
	var buf [8]byte
	buf[7] = 99
	if err := cached2.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemReward, rawdb.CycleRewardStateKey(2, w1.Bytes()), buf[:]); err != nil {
		t.Fatal(err)
	}
	if cached2.OldRewardVisitPairs([]tcommon.Address{w1}, 2, 3, 7, func(int64, int, int64, int64) {}) {
		t.Fatal("raw SetAccountKV on cycle reward must bypass cache")
	}
	rawRoot, err := cached2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	cached3, err := New(rawRoot, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cached3.SetOldRewardVICache(cache)
	if !cached3.OldRewardVisitPairs([]tcommon.Address{w1}, 2, 3, 7, func(_ int64, _ int, r, _ int64) {
		updatedR = r
	}) || updatedR != 99 {
		t.Fatalf("after raw SetAccountKV commit: reward = %d, want 99", updatedR)
	}

	// DeleteAccount(SystemAccountAddress) must reset oldRewardVICache.
	cached3.DeleteAccount(tcommon.SystemAccountAddress)
	cache.mu.RLock()
	remaining := len(cache.witnesses)
	cache.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("DeleteAccount(SystemAccountAddress) left %d cached witnesses", remaining)
	}
}

func TestSettledWitnessVICacheAndInvalidation(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	witness := tcommon.BytesToAddress([]byte{0x41, 0x55})
	voter := tcommon.BytesToAddress([]byte{0x41, 0x56})

	seedDB := NewDatabase(disk)
	seed, err := New(tcommon.Hash{}, seedDB)
	if err != nil {
		t.Fatal(err)
	}
	wantC2 := new(big.Int).Mul(big.NewInt(42), oldRewardDecimalOfVI)
	if err := seed.WriteWitnessVI(2, witness.Bytes(), wantC2); err != nil {
		t.Fatal(err)
	}
	if err := seed.WriteWitnessVI(3, witness.Bytes(), new(big.Int)); err != nil {
		t.Fatal(err)
	}
	root, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}

	countedDisk := &countingRewardKeyValueReader{Database: disk}
	sdb := NewDatabase(countedDisk)
	cached, err := New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cache := NewOldRewardVICache()
	cached.SetOldRewardVICache(cache)

	// Boundary guard: currentCycle <= cycle+1 refused, currentCycle == cycle+2 accepted.
	if _, ok := cached.SettledWitnessVI(witness, 2, 3); ok {
		t.Fatal("expected refusal when currentCycle == cycle+1")
	}
	got, ok := cached.SettledWitnessVI(witness, 2, 4)
	if !ok || got.Cmp(wantC2) != 0 {
		t.Fatalf("SettledWitnessVI(2,4) = (%v, %v), want %s", got, ok, wantC2)
	}
	gotZero, ok := cached.SettledWitnessVI(witness, 3, 5)
	if !ok || gotZero.Sign() != 0 {
		t.Fatalf("SettledWitnessVI(3,5) = (%v, %v), want 0", gotZero, ok)
	}

	// Dirty voter cursor must NOT bypass SettledWitnessVI.
	if err := cached.WriteBeginCycle(voter.Bytes(), 5); err != nil {
		t.Fatal(err)
	}
	before := countedDisk.gets.Load()
	gotRepeat, ok := cached.SettledWitnessVI(witness, 2, 5)
	if !ok || gotRepeat.Cmp(wantC2) != 0 {
		t.Fatalf("repeat SettledWitnessVI failed: ok=%v got=%v", ok, gotRepeat)
	}
	if after := countedDisk.gets.Load(); after != before {
		t.Fatalf("SettledWitnessVI repeat read disk: before=%d after=%d", before, after)
	}

	// WriteWitnessVI must invalidate cached entry.
	nextC2 := new(big.Int).Mul(big.NewInt(99), oldRewardDecimalOfVI)
	if err := cached.WriteWitnessVI(2, witness.Bytes(), nextC2); err != nil {
		t.Fatal(err)
	}
	if _, ok := cached.SettledWitnessVI(witness, 2, 5); ok {
		t.Fatal("dirty WitnessVI must bypass cache")
	}
	root2, err := cached.Commit()
	if err != nil {
		t.Fatal(err)
	}
	cached2, err := New(root2, sdb)
	if err != nil {
		t.Fatal(err)
	}
	cached2.SetOldRewardVICache(cache)
	gotUpdated, ok := cached2.SettledWitnessVI(witness, 2, 5)
	if !ok || gotUpdated.Cmp(nextC2) != 0 {
		t.Fatalf("repopulated WitnessVI = (%v, %v), want %s", gotUpdated, ok, nextC2)
	}
}

func TestIsGenesisWitnessCacheAndNonComparableReader(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	counted := &countingRewardKeyValueReader{Database: disk}
	sdb := newTestStateDB(t)
	gw := testAddr(0x81)
	other := testAddr(0x82)

	// Empty genesis witness list must NOT poison the cache.
	if sdb.IsGenesisWitness(counted, gw) {
		t.Fatal("empty DB reported genesis witness")
	}
	rawdb.WriteGenesisWitnesses(disk, []rawdb.GenesisWitness{{Address: gw, VoteCount: 1}})
	if !sdb.IsGenesisWitness(counted, gw) {
		t.Fatal("expected genesis witness to be detected after write")
	}
	// Cached hit: zero additional DB reads for both hit and miss.
	before := counted.gets.Load()
	if !sdb.IsGenesisWitness(counted, gw) || sdb.IsGenesisWitness(counted, other) {
		t.Fatal("cached IsGenesisWitness returned wrong answer")
	}
	if after := counted.gets.Load(); after != before {
		t.Fatalf("cached IsGenesisWitness hit DB: before=%d after=%d", before, after)
	}

	// Non-comparable reader value AND struct wrapping an interface holding a
	// non-comparable concrete type must never panic when checked against cache.
	nonComp := nonComparableKVReader{KeyValueReader: disk, tag: []byte{1}}
	if !sdb.IsGenesisWitness(nonComp, gw) || sdb.IsGenesisWitness(nonComp, other) {
		t.Fatal("non-comparable reader lookup returned wrong answer")
	}
	ifaceWrap := interfaceWrappingKVReader{KeyValueReader: nonComp}
	if !sdb.IsGenesisWitness(ifaceWrap, gw) || !sdb.IsGenesisWitness(ifaceWrap, gw) {
		t.Fatal("interface-wrapping struct reader lookup failed or panicked")
	}

	// Copy must reset genesis witness cache.
	cp, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if cp.genesisWitnessDB != nil || cp.genesisWitnesses != nil {
		t.Fatal("Copy leaked genesis witness cache")
	}
}

func TestCycleAccountVoteVotesAndNativeMarshalParity(t *testing.T) {
	sdb := newTestStateDB(t)
	voter := testAddr(0x91)
	w1 := testAddr(0x92)
	w2 := testAddr(0x93)

	acctPB := &corepb.Account{
		AccountName:     []byte("voter"),
		Type:            corepb.AccountType_Normal,
		Address:         voter.Bytes(),
		Balance:         123456,
		Votes:           []*corepb.Vote{{VoteAddress: w1.Bytes(), VoteCount: 50}, {VoteAddress: w2.Bytes(), VoteCount: 75}},
		Asset:           map[string]int64{"foo": 10, "bar": 0},
		AssetV2:         map[string]int64{"1000001": 99},
		Frozen:          []*corepb.Account_Frozen{{FrozenBalance: 500, ExpireTime: 1000}, {}},
		AccountResource: &corepb.Account_AccountResource{},
		OwnerPermission: &corepb.Permission{Type: corepb.Permission_Owner, Id: 0, Threshold: 1},
		ActivePermission: []*corepb.Permission{
			{Type: corepb.Permission_Active, Id: 2, PermissionName: "active", Threshold: 1},
		},
	}
	acct := types.NewAccountFromPB(acctPB)
	protoBytes, err := acct.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var roundTripped corepb.Account
	if err := proto.Unmarshal(protoBytes, &roundTripped); err != nil {
		t.Fatal(err)
	}
	wantNative, err := statecodec.Marshal(&roundTripped)
	if err != nil {
		t.Fatal(err)
	}
	gotNative, err := statecodec.Marshal(acct.Proto())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotNative, wantNative) {
		t.Fatalf("direct statecodec.Marshal diverged from proto round-trip:\ngot:  %x\nwant: %x", gotNative, wantNative)
	}

	if err := sdb.WriteCycleAccountVoteNative(12, voter.Bytes(), gotNative); err != nil {
		t.Fatal(err)
	}
	if !sdb.HasCycleAccountVote(12, voter.Bytes()) {
		t.Fatal("HasCycleAccountVote returned false for stored snapshot")
	}
	if sdb.HasCycleAccountVote(13, voter.Bytes()) {
		t.Fatal("HasCycleAccountVote returned true for absent cycle")
	}
	votes := sdb.ReadCycleAccountVoteVotes(12, voter.Bytes())
	if len(votes) != 2 || !bytes.Equal(votes[0].VoteAddress, w1.Bytes()) || votes[0].VoteCount != 50 ||
		!bytes.Equal(votes[1].VoteAddress, w2.Bytes()) || votes[1].VoteCount != 75 {
		t.Fatalf("ReadCycleAccountVoteVotes = %+v", votes)
	}
	// API ReadCycleAccountVote still returns exact protobuf bytes.
	if apiRaw := sdb.ReadCycleAccountVote(12, voter.Bytes()); len(apiRaw) == 0 {
		t.Fatal("ReadCycleAccountVote returned nil for native-written snapshot")
	}

	// Corrupt 0-byte and malformed rows must fail closed via sdb.Error() for both
	// HasCycleAccountVote and ReadCycleAccountVoteVotes.
	if err := sdb.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemReward, rawdb.CycleAccountVoteStateKey(14, voter.Bytes()), []byte{}); err != nil {
		t.Fatal(err)
	}
	if sdb.HasCycleAccountVote(14, voter.Bytes()) {
		t.Fatal("empty 0-byte row reported present")
	}
	if sdb.Error() == nil {
		t.Fatal("empty 0-byte cycle account vote row did not poison StateDB error")
	}
	sdb2 := newTestStateDB(t)
	if err := sdb2.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemReward, rawdb.CycleAccountVoteStateKey(14, voter.Bytes()), []byte{0xde, 0xad}); err != nil {
		t.Fatal(err)
	}
	if votes := sdb2.ReadCycleAccountVoteVotes(14, voter.Bytes()); votes != nil {
		t.Fatalf("corrupt row returned votes %+v", votes)
	}
	if sdb2.Error() == nil {
		t.Fatal("corrupt cycle account vote row did not poison StateDB error")
	}
}

func TestContractRuntimeCodeHashAndCommitClearsContractMeta(t *testing.T) {
	sdb := newTestStateDB(t)
	contract := testAddr(0xa1)
	codeHash := tcommon.Keccak256([]byte{0x60, 0x00, 0x00})
	meta := &contractpb.SmartContract{
		OriginAddress:              testAddr(0xa2).Bytes(),
		ContractAddress:            contract.Bytes(),
		ConsumeUserResourcePercent: 50,
		OriginEnergyLimit:          1_000_000,
		CodeHash:                   codeHash.Bytes(),
		TrxHash:                    mutationTestHash(0xa3).Bytes(),
		Version:                    1,
	}
	sdb.CreateAccount(contract, corepb.AccountType_Contract)
	sdb.SetContract(contract, meta)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// After Commit, obj.contractMeta must be cleared so subsequent blocks stay on
	// the lightweight ContractRuntime fast path rather than recomputing proto metadata.
	obj := sdb.stateObjects[contract]
	if obj == nil {
		t.Fatal("expected committed contract in working set")
	}
	if obj.contractMeta != nil {
		t.Fatal("Commit left obj.contractMeta populated after SetContract")
	}
	rt, ok := sdb.ContractRuntime(contract)
	if !ok || !rt.HasCodeHash || rt.CodeHash != codeHash {
		t.Fatalf("ContractRuntime = (%+v, %v), want HasCodeHash=true CodeHash=%x", rt, ok, codeHash)
	}
	if obj.contractMeta != nil {
		t.Fatal("ContractRuntime unexpectedly populated obj.contractMeta")
	}

	// OCC parity on obj.contractRuntimeLoaded hit AND missing account.
	var rec TransactionAccessRecorder
	rec.Reset(8)
	sdb.SetTransactionAccessRecorder(&rec)
	_, _ = sdb.ContractRuntime(contract)
	missingAddr := testAddr(0xa9)
	_, _ = sdb.ContractRuntime(missingAddr)
	sdb.SetTransactionAccessRecorder(nil)
	reads := rec.CaptureReadSet()
	sawMeta, sawKV, sawMissingMeta := false, false, false
	for _, r := range reads.Reads {
		if r.Key.Kind == TransactionAccessContractMetadata && r.Key.Address == contract {
			sawMeta = true
		}
		if r.Key.Kind == TransactionAccessAccountKV && r.Key.Address == contract && r.Key.KVDomain == kvdomains.ContractMetadata {
			sawKV = true
		}
		if r.Key.Kind == TransactionAccessContractMetadata && r.Key.Address == missingAddr {
			sawMissingMeta = true
		}
	}
	if !sawMeta || !sawKV || !sawMissingMeta {
		t.Fatalf("OCC parity mismatch: sawMeta=%v sawKV=%v sawMissingMeta=%v", sawMeta, sawKV, sawMissingMeta)
	}

	// Simulate a one-off GetContract() call followed by a normal dirty mutation + Commit.
	if loaded := sdb.GetContract(contract); loaded == nil {
		t.Fatal("GetContract returned nil")
	}
	if obj.contractMeta == nil {
		t.Fatal("test setup: GetContract should populate obj.contractMeta")
	}
	sdb.AddBalance(contract, 1)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if obj.contractMeta != nil {
		t.Fatal("Commit failed to clear clean obj.contractMeta after one-off GetContract")
	}

	// SetContract update + Commit must refresh ContractRuntime (no stale CodeHash/percent).
	newCodeHash := tcommon.Keccak256([]byte{0x60, 0x01})
	updated := proto.Clone(meta).(*contractpb.SmartContract)
	updated.CodeHash = newCodeHash.Bytes()
	updated.ConsumeUserResourcePercent = 80
	sdb.SetContract(contract, updated)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	rt2, ok := sdb.ContractRuntime(contract)
	if !ok || !rt2.HasCodeHash || rt2.CodeHash != newCodeHash || rt2.ConsumeUserResourcePercent != 80 {
		t.Fatalf("updated ContractRuntime = (%+v, %v), want CodeHash=%x percent=80", rt2, ok, newCodeHash)
	}
}

func TestDirtyContractMetaStagesFinalContractABIHistory(t *testing.T) {
	sdb := newTestStateDB(t)
	contract := testAddr(0xb1)
	meta := &contractpb.SmartContract{
		OriginAddress:   testAddr(0xb2).Bytes(),
		ContractAddress: contract.Bytes(),
	}
	sdb.CreateAccount(contract, corepb.AccountType_Contract)
	sdb.SetContract(contract, meta)
	if err := sdb.SetAccountKV(contract, kvdomains.ContractABI, contractABIKVKey, []byte("abi-v1")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(sdb.dirtyContractMeta) != 0 {
		t.Fatalf("dirtyContractMeta not cleared after Commit: len=%d", len(sdb.dirtyContractMeta))
	}

	// Clearing contract metadata to nil with changeSet enabled must delete ABI in stageFinalContractABIHistory.
	sdb.changeSet.enabled = true
	sdb.changeSet.endTxNum = 10
	sdb.SetContract(contract, nil)
	if _, ok := sdb.dirtyContractMeta[contract]; !ok {
		t.Fatal("SetContract(nil) did not record dirtyContractMeta")
	}
	changes, err := sdb.appendDomainChangesSince(nil, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	sawABIDelete := false
	for _, ch := range changes {
		if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == contract &&
			ch.Domain == kvdomains.ContractABI && !ch.NextExists {
			sawABIDelete = true
		}
	}
	if !sawABIDelete {
		t.Fatal("stageFinalContractABIHistory failed to emit ContractABI deletion")
	}

	// Copy must preserve dirtyContractMeta for uncommitted contractMetaDirty objects.
	cp, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cp.dirtyContractMeta[contract]; !ok {
		t.Fatal("Copy lost dirtyContractMeta entry")
	}
}

func TestPrepareStorageCoreV4ByteIdenticalToMarshal(t *testing.T) {
	owner := testAddr(0xc1)
	nonMainnet := tcommon.Address{0: 0xa0, 20: 0xc2}
	cases := []*corepb.Account{
		{},
		{Address: owner.Bytes(), Balance: 42, CreateTime: 1000, LatestOprationTime: 2000},
		{Address: nonMainnet.Bytes(), Balance: -17, Allowance: -3, NetUsage: 99, FreeNetUsage: 55, AssetOptimized: true, IsWitness: true, IsCommittee: true, NetWindowOptimized: true, AccountName: []byte("alice"), CodeHash: mutationTestHash(0xc3).Bytes(), DelegatedFrozenV2BalanceForBandwidth: 123, AcquiredDelegatedFrozenV2BalanceForBandwidth: 456},
	}
	unknownAcct := &corepb.Account{Address: owner.Bytes(), Balance: 7}
	unknownAcct.ProtoReflect().SetUnknown([]byte{0x08, 0x01})
	cases = append(cases, unknownAcct)

	for i, pb := range cases {
		acct := types.NewAccountFromPB(pb)
		for _, owners := range [][]tcommon.Address{nil, {owner}, {nonMainnet}} {
			want, err := acct.MarshalStorageCoreV4(owners...)
			if err != nil {
				t.Fatalf("case %d: MarshalStorageCoreV4: %v", i, err)
			}
			prep, err := acct.PrepareStorageCoreV4(owners...)
			if err != nil {
				t.Fatalf("case %d: PrepareStorageCoreV4: %v", i, err)
			}
			if prep.Size() != len(want) {
				t.Fatalf("case %d: prepared size = %d, want %d", i, prep.Size(), len(want))
			}
			got, err := acct.AppendPreparedStorageCoreV4(make([]byte, 0, prep.Size()), prep)
			if err != nil {
				t.Fatalf("case %d: AppendPreparedStorageCoreV4: %v", i, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("case %d: prepared bytes = %x, want %x", i, got, want)
			}
		}
	}
	// Uninitialized zero-value prepared metadata must fail closed.
	acct := types.NewAccountFromPB(&corepb.Account{Address: owner.Bytes(), Balance: 1})
	if _, err := acct.AppendPreparedStorageCoreV4(nil, types.AccountStorageV4Prepared{}); err == nil {
		t.Fatal("expected error for uninitialized AccountStorageV4Prepared")
	}
}

func TestGeneralizedExtractTriggerStorageCallAndSlotLearner(t *testing.T) {
	owner := readAheadAddress(0xd1)
	callerWant := [20]byte(owner[1:21])
	addrWord0 := [20]byte{0: 0xab, 19: 0x01}
	addrWord1 := [20]byte{0: 0xcd, 19: 0x02}
	customSel := [4]byte{0x38, 0xed, 0x17, 0x39} // swapExactTokensForTokens

	// 1. 4-byte only selector (e.g., claim() / withdraw()) extracts caller20 with zero args.
	sel, caller, a0, a1, ok := ExtractTriggerStorageCall(owner[:], customSel[:])
	if !ok || sel != customSel || caller != callerWant || a0 != ([20]byte{}) || a1 != ([20]byte{}) {
		t.Fatalf("4-byte generic call = (ok=%v sel=%x caller=%x a0=%x a1=%x)", ok, sel, caller, a0, a1)
	}

	// 2. Small AND large uint64/uint96/uint112/uint128 values (token amounts,
	// timestamps, reserves) must NOT be misclassified as addresses.
	uintData := make([]byte, 4+64)
	copy(uintData[:4], customSel[:])
	// word0 = 1_000_000_000_000_000_000 (1e18 = 0x0de0b6b3a7640000, lives in bytes 24..31)
	copy(uintData[4+24:4+32], []byte{0x0d, 0xe0, 0xb6, 0xb3, 0xa7, 0x64, 0x00, 0x00})
	// word1 = 2^128 - 1 (all 0xff in bytes 16..31, 0 in bytes 0..15)
	for i := 16; i < 32; i++ {
		uintData[36+i] = 0xff
	}
	_, _, a0, a1, ok = ExtractTriggerStorageCall(owner[:], uintData)
	if !ok || a0 != ([20]byte{}) || a1 != ([20]byte{}) {
		t.Fatalf("uint256<=2^128-1 misclassified as address: ok=%v a0=%x a1=%x", ok, a0, a1)
	}

	// 3. Two ABI address words (>= 2^128, non-zero in word[12:16]) are extracted accurately.
	addrData := make([]byte, 4+64)
	copy(addrData[:4], customSel[:])
	copy(addrData[4+12:4+32], addrWord0[:])
	copy(addrData[36+12:36+32], addrWord1[:])
	_, caller, a0, a1, ok = ExtractTriggerStorageCall(owner[:], addrData)
	if !ok || caller != callerWant || a0 != addrWord0 || a1 != addrWord1 {
		t.Fatalf("two-address generic call = (ok=%v caller=%x a0=%x a1=%x)", ok, caller, a0, a1)
	}

	// 4. Short ERC20 transfer / approve / transferFrom still rejected.
	if _, _, _, _, ok := ExtractTriggerStorageCall(owner[:], selectorERC20Approve[:]); ok {
		t.Fatal("short approve calldata accepted")
	}
	if _, _, _, _, ok := ExtractTriggerStorageCall(owner[:], make([]byte, 68)); !ok {
		t.Fatal("generic 68-byte calldata unexpectedly rejected")
	}

	// 5. Generic selector learns caller-only, arg0, and arg1 mappings, avoids
	// self-aliasing, rejects const-only in 2 samples, and protects learned templates
	// across tracking-bank rotation.
	learner := newContractSlotLearner()
	contract := readAheadAddress(0xd2)
	c1 := [20]byte{0: 0x11, 19: 0x01}
	c2 := [20]byte{0: 0x22, 19: 0x02}
	g1 := [20]byte{0: 0x33, 19: 0x03}
	g2 := [20]byte{0: 0x44, 19: 0x04}

	claimSel := [4]byte{0x4e, 0x71, 0xd9, 0x2d}
	learner.observe(contract, 0, claimSel, c1, c1, [20]byte{}, []tcommon.Hash{testMapSlot(c1, 5), {31: 1}})
	if !learner.observe(contract, 0, claimSel, c2, c2, [20]byte{}, []tcommon.Hash{testMapSlot(c2, 5), {31: 1}}) {
		t.Fatal("expected caller-only generic selector to be learned")
	}
	tpl, ok := learner.learnedTemplate(contract, 0, claimSel)
	if !ok || len(tpl.callerMapSlots) != 1 || tpl.callerMapSlots[0] != 5 || len(tpl.arg0MapSlots) != 0 {
		t.Fatalf("claim template (with self-arg0) = %+v ok=%v, want caller=[5] arg0=[]", tpl, ok)
	}

	// Generic selector with arg0 + arg1 mappings.
	learner.observe(contract, 0, customSel, c1, g1, addrWord0, []tcommon.Hash{
		testMapSlot(g1, 4),
		testMapSlot(addrWord0, 6),
	})
	if !learner.observe(contract, 0, customSel, c2, g2, addrWord1, []tcommon.Hash{
		testMapSlot(g2, 4),
		testMapSlot(addrWord1, 6),
	}) {
		t.Fatal("expected generic arg0+arg1 selector to be learned")
	}
	swapTpl, ok := learner.learnedTemplate(contract, 0, customSel)
	if !ok || len(swapTpl.arg0MapSlots) != 1 || len(swapTpl.arg1MapSlots) != 1 {
		t.Fatalf("swap template = %+v ok=%v", swapTpl, ok)
	}
	// Zero arg0/arg1 must NOT emit bogus keccak(0 || slot) predictions.
	if got := appendPredictedStorageSlots(nil, swapTpl, c1, [20]byte{}, [20]byte{}); len(got) != 0 {
		t.Fatalf("zero arg0/arg1 produced %d spurious predictions: %x", len(got), got)
	}

	// Constant-only generic selector must become unlearnable in 2 samples.
	constOnlySel := [4]byte{0xde, 0xad, 0xbe, 0xef}
	for range maxGenericRejectedSamples {
		learner.observe(contract, 0, constOnlySel, c1, [20]byte{}, [20]byte{}, []tcommon.Hash{{31: 0}, {31: 1}})
	}
	if learner.needsObservation(contract, 0, constOnlySel) {
		t.Fatal("const-only generic selector did not become unlearnable after 2 samples")
	}

	// Flood tracking bank past maxSlotLearnerTrackingBank and verify learned hot
	// templates are NEVER evicted!
	for i := range maxSlotLearnerTrackingBank + 64 {
		var floodSel [4]byte
		floodSel[0] = 0xfe
		floodSel[1] = byte(i >> 8)
		floodSel[2] = byte(i)
		learner.observe(contract, 0, floodSel, c1, [20]byte{}, [20]byte{}, []tcommon.Hash{{31: 0}})
	}
	if _, stillLearned := learner.learnedTemplate(contract, 0, claimSel); !stillLearned {
		t.Fatal("tracking bank rotation evicted a learned hot template")
	}

	// Concurrent observe + appendPredictedStorageSlots race test.
	var wg sync.WaitGroup
	var calls atomic.Int32
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 32 {
				var sel [4]byte
				sel[0] = byte(id)
				sel[1] = byte(i)
				learner.observe(contract, 0, sel, c1, g1, addrWord0, []tcommon.Hash{testMapSlot(c1, 2)})
				_ = appendPredictedStorageSlots(nil, tpl, c1, g1, addrWord0)
				calls.Add(1)
			}
		}(g)
	}
	wg.Wait()
	if calls.Load() != 256 {
		t.Fatalf("unexpected concurrent call count %d", calls.Load())
	}
}

func TestBatch4AuditRegressions(t *testing.T) {
	// 1. Auditor 1 [H-1]: InvalidateCycle must bump generation when inFlight > 0
	// even if cycle > maxLoadedCycle, aborting stale unlocked fills.
	cache := NewOldRewardVICache()
	cache.mu.RLock()
	genBefore := cache.generation
	cache.inFlight.Add(1)
	cache.mu.RUnlock()
	cache.InvalidateCycle(50) // 50 > maxLoadedCycle (-1), but inFlight == 1!
	cache.mu.RLock()
	genAfter := cache.generation
	cache.mu.RUnlock()
	cache.inFlight.Add(-1)
	if genAfter == genBefore {
		t.Fatal("InvalidateCycle did not bump generation while inFlight > 0")
	}

	// SetAccountKVIndexStore switching to a different view must detach oldRewardVICache.
	sdb := newTestStateDB(t)
	sdb.SetOldRewardVICache(cache)
	sdb.SetAccountKVIndexStore(ethrawdb.NewMemoryDatabase())
	if sdb.oldRewardVICache != nil {
		t.Fatal("SetAccountKVIndexStore view switch did not detach oldRewardVICache")
	}

	// 2. Auditor 1 [M-1]: 21-byte witness address ending in "-account" produces a
	// 38-byte CycleVote key ending in "-account-vote" and MUST NOT be misclassified
	// as a voter-only key.
	var trickyWitness tcommon.Address
	trickyWitness[0] = 0x41
	copy(trickyWitness[tcommon.AddressLength-len("-account"):], "-account")
	voteKey := rawdb.CycleVoteStateKey(7, trickyWitness[:])
	if isVoterOrBrokerageSystemRewardKey(voteKey) {
		t.Fatalf("38-byte CycleVote key ending in -account-vote misclassified as voter-only: %x", voteKey)
	}
	if parsedCycle, ok := parseSystemRewardCycleKey(voteKey); !ok || parsedCycle != 7 {
		t.Fatalf("parseSystemRewardCycleKey(tricky voteKey) = (%d, %v), want (7, true)", parsedCycle, ok)
	}
	acctVoteKey := rawdb.CycleAccountVoteStateKey(7, trickyWitness[:])
	if !isVoterOrBrokerageSystemRewardKey(acctVoteKey) {
		t.Fatalf("46-byte CycleAccountVote key was not classified as voter-only: %x", acctVoteKey)
	}

	// 3. Auditor 2 [H-1 & L-1]: ContractRuntime must fail closed on empty/corrupt
	// ContractMetadata rows without caching a negative hit, and decode CodeHash edge cases.
	for _, bad := range [][]byte{{}, {0xff, 0xfe, 0xfd}} {
		badState := newTestStateDB(t)
		c := testAddr(0xe1)
		badState.CreateAccount(c, corepb.AccountType_Contract)
		if err := badState.SetAccountKV(c, kvdomains.ContractMetadata, contractMetaKVKey, bad); err != nil {
			t.Fatal(err)
		}
		if _, err := badState.Commit(); err != nil {
			t.Fatal(err)
		}
		if _, ok := badState.ContractRuntime(c); ok {
			t.Fatalf("corrupt ContractMetadata %x reported exists", bad)
		}
		if badState.Error() == nil {
			t.Fatalf("corrupt ContractMetadata %x did not poison StateDB.Error()", bad)
		}
		if badState.stateObjects[c].contractRuntimeLoaded {
			t.Fatalf("corrupt ContractMetadata %x cached contractRuntimeLoaded=true", bad)
		}
	}

	// CodeHash wire edge cases: 32 zero bytes, <32 bytes, >32 bytes.
	addr := testAddr(0xe2)
	for _, tc := range []struct {
		name     string
		codeHash []byte
		wantHas  bool
	}{
		{"zero32", make([]byte, 32), true},
		{"short4", []byte{1, 2, 3, 4}, true},
		{"long40", bytes.Repeat([]byte{0xaa}, 40), true},
	} {
		meta := &contractpb.SmartContract{
			OriginAddress: addr.Bytes(),
			CodeHash:      tc.codeHash,
			TrxHash:       mutationTestHash(0xe3).Bytes(),
		}
		native, err := statecodec.Marshal(meta)
		if err != nil {
			t.Fatalf("%s native marshal: %v", tc.name, err)
		}
		gotNative, err := decodeContractRuntimeMetadata(addr, native)
		if err != nil {
			t.Fatalf("%s native decode: %v", tc.name, err)
		}
		want, _ := contractRuntimeMetadataFromProto(addr, meta)
		if gotNative != want || gotNative.HasCodeHash != tc.wantHas {
			t.Fatalf("%s native = %+v, want %+v", tc.name, gotNative, want)
		}
		pbBytes, err := proto.Marshal(meta)
		if err != nil {
			t.Fatalf("%s proto marshal: %v", tc.name, err)
		}
		gotPB, err := decodeContractRuntimeMetadata(addr, pbBytes)
		if err != nil {
			t.Fatalf("%s proto decode: %v", tc.name, err)
		}
		if gotPB != want {
			t.Fatalf("%s proto = %+v, want %+v", tc.name, gotPB, want)
		}
	}
}
