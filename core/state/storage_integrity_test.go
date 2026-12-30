package state

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func requireStorageOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestFailedHydrationIsNotAbsence(t *testing.T) {
	s := newTestStateDB(t)
	a := common.SystemAccountAddress
	requireStorageOK(t, rawdb.WriteStateAccountLatest(s.db.DiskDB(), a, []byte{0xff}))
	if _, ok, err := s.ReadForkStatsStrict(7); ok || err == nil {
		t.Fatal("fork read treated failed hydration as absence")
	}
	if s.ReadForkStats(7) != nil || s.Error() == nil {
		t.Fatal("missing sticky error")
	}
	if _, _, err := s.ReadAssetIssueStrict(1); err == nil {
		t.Fatal("asset absence")
	}
	if _, _, _, err := s.lookupAssetBandwidthHot([]byte("bad")); err == nil {
		t.Fatal("asset bandwidth absence")
	}
	if err := s.IterateAccountKV(a, kvdomains.SystemReward, nil, func([]byte, []byte) (bool, error) { return true, nil }); err == nil {
		t.Fatal("empty iteration")
	}
}

func TestVotesIndexFailureRollsBackRecord(t *testing.T) {
	s := newTestStateDB(t)
	a := testAddr(91)
	requireStorageOK(t, s.SystemKVPut(kvdomains.WitnessVoteState, votesStoreIndexKey, []byte{1}))
	mark := s.JournalMark()
	if err := s.WriteVotes(a, &corepb.Votes{Address: a.Bytes()}); err == nil || s.Error() == nil {
		t.Fatal("corrupt index accepted")
	}
	if _, ok, _ := s.SystemKVGet(kvdomains.WitnessVoteState, votesStoreKey(a)); ok || mark != s.JournalMark() {
		t.Fatal("partial votes write")
	}
}

func TestMalformedRootedStoreErrorsLatch(t *testing.T) {
	a := testAddr(92)
	for _, tc := range []struct {
		name   string
		domain kvdomains.KVDomain
		key    []byte
		read   func(*StateDB)
	}{
		{"reward", kvdomains.SystemReward, rawdb.CycleRewardStateKey(1, a[:]), func(s *StateDB) { _ = s.AddCycleRewardFinal(1, a[:], 4) }},
		{"rewards", kvdomains.SystemReward, rawdb.CycleRewardStateKey(1, a[:]), func(s *StateDB) { _ = s.AddCycleRewards(1, map[common.Address]int64{a: 3}) }},
		{"delegation", kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(a[:]), func(s *StateDB) { _, _, _ = s.loadLegacyDelegation(a[:]) }},
		{"schedule", kvdomains.SystemWitnessSchedule, witnessScheduleActiveKey, func(s *StateDB) { s.ReadActiveWitnesses() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStateDB(t)
			requireStorageOK(t, s.SystemKVPut(tc.domain, tc.key, []byte{0xff}))
			tc.read(s)
			if s.Error() == nil {
				t.Fatal("no sticky error")
			}
		})
	}
}

func TestTransferAllTRC10RejectsCorruptBalance(t *testing.T) {
	s := newTestStateDB(t)
	a, b := testAddr(1), testAddr(2)
	s.CreateAccount(a, 0)
	s.SetTRC10Balance(a, 123, 17)
	requireStorageOK(t, s.SetAccountKV(a, kvdomains.AccountAssetV2, []byte("124"), []byte{0xff}))
	s.TransferAllTRC10Balance(a, b)
	if s.Error() == nil || s.GetTRC10Balance(b, 123) != 0 {
		t.Fatal("invalid balance was skipped")
	}
}

func TestMissingRuntimeCodeLatchesWithoutSizeEntry(t *testing.T) {
	for _, read := range []func(*StateDB, common.Address){
		func(s *StateDB, a common.Address) { s.GetCode(a) },
		func(s *StateDB, a common.Address) { s.GetCodeAndHashReadOnly(a) },
		func(s *StateDB, a common.Address) { s.GetCodeSize(a) },
	} {
		h, a := common.Keccak256([]byte{1, 2, 3}), testAddr(3)
		s := stateDBWithCodeHash(newTestStateDB(t).db, a, h)
		idx := rawdb.NewCodeSizeIndex(8)
		disk := s.db.DiskDB()
		rawdb.AttachCodeSizeIndex(disk, idx)
		t.Cleanup(func() { rawdb.DetachCodeSizeIndex(disk) })
		if s.resolveCodeSizeIndex() != idx {
			t.Fatal("size index not attached")
		}
		read(s, a)
		if s.Error() == nil {
			t.Fatal("missing runtime code was accepted")
		}
		if _, ok := idx.Lookup(h); ok {
			t.Fatal("size recorded on miss")
		}
	}
}

func TestWitnessCapsuleIsolationAndRevert(t *testing.T) {
	s := newTestStateDB(t)
	a := testAddr(4)
	requireStorageOK(t, s.SetWitnessCapsule(types.NewWitness(a, "test")))
	s.AddWitnessVoteCount(a, 7)
	w := s.GetWitness(a)
	w.SetVoteCount(42)
	if s.GetWitness(a).VoteCount() != 7 {
		t.Fatal("live pointer escaped")
	}
	snap := s.Snapshot()
	requireStorageOK(t, s.SetWitnessCapsule(w))
	if s.GetWitness(a).VoteCount() != 42 {
		t.Fatal("capsule not replaced")
	}
	s.RevertToSnapshot(snap)
	if got := s.GetWitness(a).VoteCount(); got != 7 {
		t.Fatalf("dirty witness reverted to %d", got)
	}
	snap = s.Snapshot()
	requireStorageOK(t, s.WriteWitnessBrokerage(a, 45))
	s.RevertToSnapshot(snap)
	if s.GetWitness(a).VoteCount() != 7 {
		t.Fatal("brokerage reverted capsule")
	}
	requireStorageOK(t, s.WriteWitnessLatestBlock(a, 53))
	if s.ReadWitnessLatestBlock(a) != 53 || s.GetWitness(a).LatestBlockNum() != 53 {
		t.Fatal("stale latest block")
	}
	for _, mutate := range []func(){
		func() {
			requireStorageOK(t, s.DeleteAccountKV(a, kvdomains.WitnessCapsule, rawdb.WitnessCapsuleStateKey(a)))
		},
		func() { requireStorageOK(t, s.ResetAccountKV(a)) },
		func() { s.DeleteAccount(a); s.FlushWitnesses() },
		func() { s.SelfDestruct(a); s.FinalizeTransaction(); s.FlushWitnesses() },
	} {
		snap = s.Snapshot()
		mutate()
		if s.GetWitness(a) != nil {
			t.Fatal("witness survived deletion")
		}
		s.RevertToSnapshot(snap)
		if w := s.GetWitness(a); w == nil || w.LatestBlockNum() != 53 {
			t.Fatal("witness not restored")
		}
	}
	requireStorageOK(t, s.Error())
}

func TestViewRebindingEvictsCleanAccounts(t *testing.T) {
	f := newHistoryFixture(t)
	a := testAddr(5)
	f.applyBlock(common.Hash{1}, func(s *StateDB) { s.CreateAccount(a, 0); s.AddBalance(a, 10) })
	f.applyBlock(common.Hash{2}, func(s *StateDB) { s.AddBalance(a, 20) })
	s := f.state
	r := f.reader()
	if s.GetBalance(a) != 30 {
		t.Fatal("head")
	}
	s.SetHistoricalLatestView(r, 1)
	if got := s.GetBalance(a); got != 10 {
		t.Fatal("historical", got, s.Error())
	}
	s.SetHistoricalLatestView(r, 2)
	if got := s.GetBalance(a); got != 30 {
		t.Fatal("head view", got, s.Error())
	}
	s.SetAccountKVIndexStore(newTestStateDB(t).db.DiskDB())
	if got := s.GetBalance(a); got != 0 {
		t.Fatal("rebound", got)
	}
}

func TestOptimizedStorageSurvivesLegacyRevertAndOverride(t *testing.T) {
	a, k, v := testAddr(6), common.Hash{31: 1}, common.Hash{31: 8}
	s := newTestStateDB(t)
	s.CreateAccount(a, corepb.AccountType_Contract)
	s.SetStateForOverride(a, k, v, true)
	legacy := s.storageRowKey(a, k)
	legacyValue := common.Hash{31: 3}
	requireStorageOK(t, s.SetAccountKV(a, kvdomains.ContractStorage, legacy[:], legacyValue[:]))
	root, err := s.Commit()
	requireStorageOK(t, err)
	for _, newVal := range []common.Hash{{}, {31: 3}, {31: 5}} {
		view, err := New(root, s.db)
		requireStorageOK(t, err)
		mark := view.Snapshot()
		view.SetState(a, k, newVal)
		view.RevertToSnapshot(mark)
		if got := view.GetState(a, k); got != v {
			t.Fatalf("reverted slot %x want %x", got, v)
		}
		if view.stateObjects[a].dirty {
			t.Fatal("clean account dirtied")
		}
		view.SetState(a, k, common.Hash{31: 5})
		mark = view.Snapshot()
		view.ReplaceContractStorageForOverride(a, map[common.Hash]common.Hash{k: {31: 9}}, true)
		view.RevertToSnapshot(mark)
		if got := view.GetState(a, k); got[31] != 5 || view.stateObjects[a].overrideClearedStorage {
			t.Fatal("override survived", got)
		}
	}
}

func TestJavaAccountRootDeleteOnly(t *testing.T) {
	for _, self := range []bool{true, false} {
		s := newTestStateDB(t)
		a := testAddr(7)
		s.CreateAccount(a, 0)
		s.AddBalance(a, 7)
		root, err := s.JavaAccountStateRoot(common.Hash{}, s.JournalMark())
		requireStorageOK(t, err)
		mark := s.JournalMark()
		if self {
			s.SelfDestruct(a)
		} else {
			s.DeleteAccount(a)
		}
		got, err := s.JavaAccountStateRoot(root, mark)
		requireStorageOK(t, err)
		if got != root {
			t.Fatal("delete emitted AccountStore.put")
		}
	}
}

type rejectedDPWriter struct{ ethdb.KeyValueWriter }

func (rejectedDPWriter) Put([]byte, []byte) error { return errors.New("rejected") }

func TestDynamicPropertiesCopyFailureAndFlush(t *testing.T) {
	s := newTestStateDB(t)
	const key = "burn_trx_amount"
	requireStorageOK(t, s.SystemKVPut(kvdomains.SystemDynamicProperty, []byte(key), []byte{1}))
	dp := NewDynamicProperties()
	dp.AttachTVMLazyLoader(s)
	dp.Get(key)
	if dp.LazyError() == nil || s.Error() == nil || dp.lazyLoader.isLoaded(key) {
		t.Fatal("failed lazy read became default")
	}
	for _, cp := range []*DynamicProperties{dp.Copy(), dp.CopyInto(NewDynamicProperties())} {
		if cp.LazyError() == nil || cp.slotSynced {
			t.Fatal("lazy state lost")
		}
		cp.AttachTVMLazyLoader(newTestStateDB(t))
		if cp.LazyError() == nil || cp.lazyLoader.isLoaded(key) {
			t.Fatal("failed read marked as loaded")
		}
	}
	dp = NewDynamicProperties()
	dp.Set("maintenance_skip_slots", 9)
	dp.SetLatestBlockHeaderNumber(88)
	dp.Flush(rejectedDPWriter{})
	if err := dp.FlushError(); err == nil {
		t.Fatal("write error lost")
	}
	requireStorageOK(t, dp.FlushStrict(s.db.DiskDB()))
	if _, ok := dp.dirty["maintenance_skip_slots"]; !ok || len(dp.dirty) != 1 {
		t.Fatal(dp.dirty)
	}
	if got, ok := flushAndReload(t, dp).Get("maintenance_skip_slots"); !ok || got != 9 {
		t.Fatal("missing restart property", got)
	}
}

func TestMaintenanceSkipSlotsAbsentAndExplicitZero(t *testing.T) {
	dp := NewDynamicProperties()
	if got := dp.MaintenanceSkipSlots(); got != 2 {
		t.Fatalf("default maintenance slots = %d, want 2", got)
	}
	dp.Set("maintenance_skip_slots", 0)
	reloaded := flushAndReload(t, dp)
	if got := reloaded.MaintenanceSkipSlots(); got != 0 {
		t.Fatalf("explicit zero changed to %d", got)
	}
}

func TestDynamicPropertyJavaBoundsAndWeightRevert(t *testing.T) {
	dp := NewDynamicProperties()
	dp.Set("allow_new_reward", 2)
	if dp.AllowNewReward() {
		t.Fatal("allow_new_reward must equal 1")
	}
	for _, v := range []int64{-1, 0, 31_536_003_000, math.MaxInt64} {
		dp.Set("proposal_expire_time", v)
		if dp.ProposalExpireTime() != 259_200_000 {
			t.Fatal(v)
		}
	}
	s := newTestStateDB(t)
	before := dp.TotalNetWeight()
	rev, id := s.Snapshot(), dp.Snapshot()
	s.AddResourceWeightJournaled(dp, corepb.ResourceCode_BANDWIDTH, 7)
	s.RevertToSnapshot(rev)
	if dp.TotalNetWeight() != before || dp.SnapshotChanged(id) {
		t.Fatal("reverted weight left journal entry")
	}
}

func TestPermissionsAtomicAndAccountOwnership(t *testing.T) {
	p := splitTestPermission(corepb.Permission_Active, 3, "active", 1)
	raw, err := appendAccountPermission(nil, p)
	requireStorageOK(t, err)
	for _, key := range [][]byte{{2}, {0}, {1}, accountActivePermissionKey(2)} {
		if _, _, err := decodeAccountPermissionRow(key, raw); err == nil {
			t.Fatalf("accepted key %x", key)
		}
	}
	a := testAddr(8)
	s := newTestStateDB(t)
	s.CreateAccount(a, 0)
	name := []byte("token")
	s.SetAssetIssued(a, name, "11")
	name[0] = 'x'
	if !bytes.Equal(s.GetAccount(a).Proto().AssetIssuedName, []byte("token")) {
		t.Fatal("aliased asset name")
	}
	s.AddUnfreezeV2(a, corepb.ResourceCode_BANDWIDTH, 2, 12)
	s.GetUnfrozenV2(a)[0].UnfreezeAmount = 20
	if s.GetUnfrozenV2(a)[0].UnfreezeAmount != 2 {
		t.Fatal("aliased unfreeze")
	}
	before := len(s.stateObjects[a].kvDirty)
	p.Id = 1
	s.SetPermissions(a, splitTestPermission(corepb.Permission_Owner, 0, "owner", 1), nil, []*corepb.Permission{p})
	if s.Error() == nil || len(s.stateObjects[a].kvDirty) != before {
		t.Fatal("partial permissions")
	}
}

func TestBalanceTraceVMNetAndDelete(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		s := newTestStateDB(t)
		a, b, c := testAddr(9), testAddr(10), testAddr(11)
		for _, addr := range []common.Address{a, b, c} {
			s.CreateAccount(addr, 0)
		}
		s.BeginBalanceTrace(1, nil, 1)
		s.BeginBalanceTraceTransaction([]byte{1}, "TriggerSmartContract")
		if explicit {
			s.BeginBalanceTraceRepositoryScope()
		}
		s.AddBalance(a, 4)
		s.AddBalance(b, 5)
		snap := s.Snapshot()
		s.AddBalance(a, 100)
		s.CommitBalanceTraceRepositoryScope()
		s.RevertToSnapshot(snap)
		s.SubBalance(a, 4)
		s.SubBalance(b, 2)
		s.DeleteAccount(c)
		if explicit {
			s.CommitBalanceTraceRepositoryScope()
		}
		s.EndBalanceTraceTransaction("")
		trace, touched := s.FinishBalanceTrace()
		if len(trace.TransactionBalanceTrace) != 1 || len(touched) != 2 {
			t.Fatal(trace, touched)
		}
		ops := trace.TransactionBalanceTrace[0].Operation
		if len(ops) != 2 || ops[0].Amount != 3 || !bytes.Equal(ops[0].Address, b[:]) || ops[1].Amount != 0 || !bytes.Equal(ops[1].Address, c[:]) {
			t.Fatal(ops)
		}
		if _, ok := touched[a]; ok {
			t.Fatal("zero-net account touched")
		}
	}
}

func TestAccountVoteTailAndUnknownFields(t *testing.T) {
	a := testAddr(12)
	s := newTestStateDB(t)
	s.CreateAccount(a, 0)
	votes := make([]*corepb.Vote, 35)
	for i := range votes {
		votes[i] = splitTestVote(byte(i+1), 1)
	}
	votes[0].ProtoReflect().SetUnknown([]byte{0x78, 1})
	s.SetVotes(a, votes)
	if !bytes.Equal(s.GetVotes(a)[0].ProtoReflect().GetUnknown(), []byte{0x78, 1}) {
		t.Fatal("unknown field dropped")
	}
	s.SetVotes(a, votes[:1])
	requireStorageOK(t, s.Error())
	if _, ok, err := s.GetAccountKV(a, kvdomains.AccountVotesAux, accountVoteKey(34)); err != nil || ok {
		t.Fatal("tail retained", err)
	}
}

func TestAccountResourceContractAndGenerationGuards(t *testing.T) {
	s := newTestStateDB(t)
	a := testAddr(13)
	s.CreateAccount(a, 0)
	s.ClearAcquiredDelegatedResource(a)
	if s.GetAccount(a).Proto().AccountResource == nil {
		t.Fatal("resource missing")
	}
	s.SetCode(a, []byte{42})
	if s.IsContract(a) {
		t.Fatal("code alone is not contract metadata")
	}
	s.stateObjects[a].accountKVGeneration = math.MaxUint64
	if err := s.ResetAccountKV(a); err == nil || s.Error() == nil {
		t.Fatal("generation wrapped")
	}
}

func TestContractMetadataVisibleThroughSelfDestruct(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(88)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	code := []byte{0x60, 0x2a, 0x60, 0, 0x52, 0}
	s.SetCode(addr, code)
	if s.IsContract(addr) {
		t.Fatal("account type and code alone must not create a ContractStore entry")
	}
	s.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes()})
	s.SelfDestruct(addr)
	if !s.IsContract(addr) || !bytes.Equal(s.GetCode(addr), code) {
		t.Fatal("metadata or code unavailable before commit", s.Error())
	}
	_, err := s.Commit()
	requireStorageOK(t, err)
	if s.IsContract(addr) || s.GetCodeSize(addr) != 0 || s.AccountExists(addr) {
		t.Fatal("deleted contract survived commit")
	}
	requireStorageOK(t, s.Error())
}

func TestRuntimeCodeReadErrorsLatch(t *testing.T) {
	a, h := testAddr(36), common.Keccak256([]byte{6})
	failure := errors.New("code source failed")
	for _, cold := range []bool{false, true} {
		s := stateDBWithCodeHash(newTestStateDB(t).db, a, h)
		if cold {
			s.SetCodeColdHistory(&countingColdCodeHistory{err: failure}, 7)
		} else {
			s.SetStateCodeReader(failingCodeDatabase{Database: s.db.DiskDB(), err: failure})
		}
		if size := s.GetCodeSize(a); size != 0 || !errors.Is(s.Error(), failure) {
			t.Fatal(size, s.Error())
		}
	}
}

func TestWitnessFlushAndViewInvalidation(t *testing.T) {
	a := testAddr(37)
	s := newTestStateDB(t)
	requireStorageOK(t, s.SetWitnessCapsule(types.NewWitness(a, "before")))
	_, err := s.Commit()
	requireStorageOK(t, err)
	mark := s.Snapshot()
	s.AddWitnessVoteCount(a, 1)
	s.RevertToSnapshot(mark)
	s.SetAccountKVIndexStore(newTestStateDB(t).db.DiskDB())
	if s.GetWitness(a) != nil {
		t.Fatal("clean witness survived view change")
	}
	requireStorageOK(t, s.SetAccountKV(a, kvdomains.WitnessCapsule, rawdb.WitnessCapsuleStateKey(a), []byte{255}))
	s.PutWitness(a, "after")
	s.FlushWitnesses()
	if s.Error() == nil {
		t.Fatal("invalid capsule overwritten")
	}
}

func TestSystemAccountRemovalClearsShieldedCache(t *testing.T) {
	for _, self := range []bool{false, true} {
		s := newTestStateDB(t)
		a := common.SystemAccountAddress
		s.CreateAccount(a, 0)
		s.shieldedBest.valid = true
		if self {
			s.SelfDestruct(a)
		} else {
			s.DeleteAccount(a)
		}
		if s.shieldedBest.valid {
			t.Fatal("stale shielded tree")
		}
	}
}

func TestLazyPropertyReattachPreservesLoadedAndFailedKeys(t *testing.T) {
	s := newTestStateDB(t)
	key := "burn_trx_amount"
	requireStorageOK(t, s.SystemKVPut(kvdomains.SystemDynamicProperty, []byte(key), []byte{0, 0, 0, 0, 0, 0, 0, 13}))
	dp := NewDynamicProperties()
	dp.AttachTVMLazyLoader(s)
	if got, _ := dp.Get(key); got != 13 {
		t.Fatal(got)
	}
	for _, cp := range []*DynamicProperties{dp.Copy(), dp.CopyInto(NewDynamicProperties())} {
		next := newTestStateDB(t)
		cp.AttachTVMLazyLoader(next)
		if got, _ := cp.Get(key); got != 13 {
			t.Fatal("loaded key lost", got)
		}
		next.setError(errors.New("poisoned state"))
		cp.GetString("lazy_text")
		if cp.LazyError() == nil || cp.lazyLoader.isLoaded("lazy_text") {
			t.Fatal("poisoned string read marked loaded")
		}
	}
}

func TestFailedRefreezeKeepsUnfreezeQueue(t *testing.T) {
	s := newTestStateDB(t)
	a := testAddr(38)
	s.CreateAccount(a, 0)
	s.AddUnfreezeV2(a, corepb.ResourceCode_ENERGY, 7, 19)
	requireStorageOK(t, s.SetAccountKV(a, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY), []byte{0}))
	s.CancelAllUnfreezeV2Detailed(a, 10)
	if s.Error() == nil || len(s.GetUnfrozenV2(a)) != 1 {
		t.Fatal("refreeze failure discarded unfreeze", s.Error())
	}
}

func TestV1BandwidthThreeRowsCompactAcrossCommit(t *testing.T) {
	s := newTestStateDB(t)
	a := testAddr(39)
	s.CreateAccount(a, 0)
	requireStorageOK(t, s.writeAccountFrozenBandwidth(s.getStateObject(a), []*corepb.Account_Frozen{
		{FrozenBalance: 11, ExpireTime: 10}, {FrozenBalance: 22, ExpireTime: 20}, {FrozenBalance: 33, ExpireTime: 30},
	}))
	if s.UnfreezeV1Bandwidth(a, 10) != 11 {
		t.Fatal("refund")
	}
	root, err := s.Commit()
	requireStorageOK(t, err)
	cold, err := New(root, s.db)
	requireStorageOK(t, err)
	for _, view := range []*StateDB{s, cold} {
		if count, err := view.GetFreezeV1BandwidthCount(a); count != 2 || err != nil {
			t.Fatal("wrong count")
		}
		for i := 0; i < 3; i++ {
			_, ok, err := view.GetAccountKV(a, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(uint32(i)))
			if err != nil || ok != (i < 2) {
				t.Fatal(i, ok, err)
			}
		}
	}
}
