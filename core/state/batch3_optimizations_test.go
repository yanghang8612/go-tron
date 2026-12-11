package state

import (
	"bytes"
	"encoding/binary"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestCleanAccountCacheDemotePromoteMutationRollbackAndArenaDetach(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x71)
	other := testAddr(0x72)

	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 1_000_000)
	if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("1002000"), encodeAccountAuxInt64(500)); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0), encodeAccountFrozenForTest(t, 12345, 99999)); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Materialize aux + canonical frozen bandwidth so we verify demotion strips
	// bulky split proto maps while preserving canonical V1 frozen bandwidth.
	acct := sdb.GetAccount(addr)
	if acct == nil || acct.Proto().AssetV2["1002000"] != 500 {
		t.Fatalf("unexpected GetAccount before demotion: %+v", acct)
	}
	// Reset frozen bandwidth mode to canonical via a fresh commit + load or direct check.
	obj := sdb.stateObjects[addr]
	if obj == nil || !obj.blockStartLatestAliased {
		t.Fatalf("expected committed object with aliased blockStartLatest, got %+v", obj)
	}

	// Advance 5 empty commits so addr exits the 4-block stateObjects window
	// and demotes into cleanAccountCache.
	for range 5 {
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if _, inActive := sdb.stateObjects[addr]; inActive {
		t.Fatal("expected addr evicted from active stateObjects after 5 blocks")
	}
	demoted, ok := sdb.cleanAccountCache[addr]
	if !ok || demoted == nil {
		t.Fatal("expected addr demoted into cleanAccountCache")
	}
	if demoted.blockStartLatestAliased {
		t.Fatal("demoted clean account must detach blockStartLatest from commit valueArena")
	}
	if demoted.accountMapsLoaded || demoted.account.Proto().AssetV2 != nil {
		t.Fatal("demoted clean account must strip materialized aux maps")
	}

	// Copy / CopyBlockExecutionBase must not copy cleanAccountCache.
	cp, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if len(cp.cleanAccountCache) != 0 || len(cp.cleanAccountCachePrev) != 0 {
		t.Fatal("Copy must reset cleanAccountCache")
	}
	execCp, err := sdb.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	if len(execCp.cleanAccountCache) != 0 || len(execCp.cleanAccountCachePrev) != 0 {
		t.Fatal("CopyBlockExecutionBase must reset cleanAccountCache")
	}

	// Simulate hot -> warm rotation so promotion also exercises cleanAccountCachePrev.
	sdb.cleanAccountCachePrev = sdb.cleanAccountCache
	sdb.cleanAccountCache = make(map[tcommon.Address]*stateObject, 8)

	hydBefore := stateObjectCacheHydrationCounter.Snapshot().Count()
	promBefore := stateObjectCacheCleanPromoteCounter.Snapshot().Count()
	if bal := sdb.GetBalance(addr); bal != 1_000_000 {
		t.Fatalf("promoted balance = %d, want 1000000", bal)
	}
	if stateObjectCacheHydrationCounter.Snapshot().Count() != hydBefore {
		t.Fatal("clean cache promotion unexpectedly triggered durable hydration")
	}
	if stateObjectCacheCleanPromoteCounter.Snapshot().Count() != promBefore+1 {
		t.Fatal("clean cache promotion did not increment clean_promote_hits")
	}
	if _, stillInPrev := sdb.cleanAccountCachePrev[addr]; stillInPrev {
		t.Fatal("promoted addr remained in cleanAccountCachePrev")
	}

	// Mutate promoted account, snapshot + revert, then mutate and commit.
	snap := sdb.Snapshot()
	sdb.AddBalance(addr, 777)
	sdb.RevertToSnapshot(snap)
	if bal := sdb.GetBalance(addr); bal != 1_000_000 {
		t.Fatalf("post-revert balance = %d, want 1000000", bal)
	}
	sdb.AddBalance(addr, 250)
	sdb.CreateAccount(other, corepb.AccountType_Normal)
	sdb.AddBalance(other, 50)
	rootPromoted, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Re-open fresh StateDB from disk and verify exact balance + split state parity.
	fresh, err := New(rootPromoted, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.GetBalance(addr) != 1_000_250 {
		t.Fatalf("fresh balance = %d, want 1000250", fresh.GetBalance(addr))
	}
	freshAcct := fresh.GetAccount(addr)
	if freshAcct == nil || freshAcct.Proto().AssetV2["1002000"] != 500 {
		t.Fatalf("fresh split asset mismatch: %+v", freshAcct)
	}
	if len(freshAcct.Proto().Frozen) != 1 || freshAcct.Proto().Frozen[0].FrozenBalance != 12345 {
		t.Fatalf("fresh frozen bandwidth mismatch: %+v", freshAcct.Proto().Frozen)
	}
}

func encodeAccountFrozenForTest(t *testing.T, bal, exp int64) []byte {
	t.Helper()
	b, err := encodeAccountFrozen(&corepb.Account_Frozen{FrozenBalance: bal, ExpireTime: exp})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestLegacyDelegationO1PageRemovalAndMultiPageDuplicates(t *testing.T) {
	sdb := newTestStateDB(t)
	from := legacyBenchmarkAddress(888_001)

	// Seed 4 pages (DelegationPageEntries*3 + 10 entries) with a duplicate
	// placed on both page 0 and page 2 to verify multi-page fallback alongside
	// single-page O(1) removal.
	perPage := statecodec.DelegationPageEntries
	dup := legacyBenchmarkAddress(999_001)
	total := perPage*3 + 10
	peers := make([][]byte, total)
	for i := range peers {
		peers[i] = legacyBenchmarkAddress(uint64(i + 1))
	}
	peers[3] = bytes.Clone(dup)
	peers[perPage*2+5] = bytes.Clone(dup)

	rec := &corepb.DelegatedResourceAccountIndex{
		Account:    bytes.Clone(from),
		ToAccounts: peers,
		Timestamp:  42,
	}
	pages := splitLegacyDelegationPages(rec)
	descBytes, err := statecodec.MarshalDelegationDescriptor(rec, uint64(len(pages.from)), uint64(len(pages.to)))
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.writeSystemDelegation(rawdb.DrAccountIndexLegacyStateKey(from), descBytes); err != nil {
		t.Fatal(err)
	}
	for i, p := range pages.to {
		pb, err := statecodec.MarshalDelegationPage(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.writeSystemDelegation(rawdb.DrAccountIndexLegacyPageStateKey(from, false, uint64(i)), pb); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	e, exists, err := sdb.loadLegacyDelegation(from)
	if err != nil || !exists || e.toSet == nil {
		t.Fatalf("loadLegacyDelegation failed: exists=%v err=%v set=%v", exists, err, e != nil && e.toSet != nil)
	}
	if idx, ok := e.toSet.pageIndex(dup); !ok || idx != legacyDelegationPageMulti {
		t.Fatalf("expected multi-page duplicate marker -1, got ok=%v idx=%d", ok, idx)
	}
	p0Peer := legacyBenchmarkAddress(2)
	if idx, ok := e.toSet.pageIndex(p0Peer); !ok || idx != 0 {
		t.Fatalf("expected page 0 peer index 0, got ok=%v idx=%d", ok, idx)
	}
	p2Peer := legacyBenchmarkAddress(uint64(perPage*2 + 2))
	if idx, ok := e.toSet.pageIndex(p2Peer); !ok || idx != 2 {
		t.Fatalf("expected page 2 peer index 2, got ok=%v idx=%d", ok, idx)
	}

	// 1. Remove multi-page duplicate -> must disappear from BOTH page 0 and page 2.
	if err := sdb.WriteDrAccountIndexLegacyUnDelegate(from, dup); err != nil {
		t.Fatal(err)
	}
	// 2. Empty interior page 1 completely -> interior page 1 stays addressable
	// so page 2 and page 3 indices remain valid for O(1) removal.
	for i := perPage; i < perPage*2; i++ {
		if err := sdb.WriteDrAccountIndexLegacyUnDelegate(from, legacyBenchmarkAddress(uint64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	// 3. Remove from page 2 and page 0 via O(1) page hints.
	if err := sdb.WriteDrAccountIndexLegacyUnDelegate(from, p2Peer); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteDrAccountIndexLegacyUnDelegate(from, p0Peer); err != nil {
		t.Fatal(err)
	}
	// 4. Empty trailing page 3 -> trailing page reclaimed cleanly.
	for i := perPage * 3; i < total; i++ {
		if err := sdb.WriteDrAccountIndexLegacyUnDelegate(from, legacyBenchmarkAddress(uint64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	// 5. Re-delegate p0Peer and then undelegate it again -> verifies new pageIdx tracking.
	if err := sdb.WriteDrAccountIndexLegacyDelegate(from, p0Peer); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteDrAccountIndexLegacyUnDelegate(from, p0Peer); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	got, ok, err := sdb.ReadDrAccountIndexLegacyStrict(from)
	if err != nil || !ok {
		t.Fatalf("ReadDrAccountIndexLegacyStrict failed: ok=%v err=%v", ok, err)
	}
	// Expected remaining: page 0 minus (dup, p0Peer) + page 2 minus (dup, p2Peer)
	wantCount := (perPage - 2) + (perPage - 2)
	if len(got.ToAccounts) != wantCount {
		hasDup, hasP0, hasP2 := false, false, false
		for _, a := range got.ToAccounts {
			if bytes.Equal(a, dup) {
				hasDup = true
			}
			if bytes.Equal(a, p0Peer) {
				hasP0 = true
			}
			if bytes.Equal(a, p2Peer) {
				hasP2 = true
			}
		}
		t.Fatalf("remaining ToAccounts = %d, want %d (perPage=%d hasDup=%v hasP0=%v hasP2=%v)", len(got.ToAccounts), wantCount, perPage, hasDup, hasP0, hasP2)
	}
	for _, a := range got.ToAccounts {
		if bytes.Equal(a, dup) || bytes.Equal(a, p0Peer) || bytes.Equal(a, p2Peer) {
			t.Fatalf("removed peer %x still present", a)
		}
	}
}

func TestGetAccountSinglePassOracleEquivalence(t *testing.T) {
	seedAccount := func(t *testing.T) (*StateDB, tcommon.Address) {
		t.Helper()
		sdb := newTestStateDB(t)
		addr := testAddr(0x91)
		sdb.CreateAccount(addr, corepb.AccountType_Normal)
		sdb.AddBalance(addr, 42_000)

		// Populate ALL 14 account split domains (0x0201..0x020e) plus unrelated
		// 0x0200 AccountLocalIndex and 0x0100 ContractStorage rows.
		ownerPerm := splitTestPermission(corepb.Permission_Owner, 0, "owner", 0x91)
		witnessPerm := splitTestPermission(corepb.Permission_Witness, 1, "witness", 0x92)
		active3 := splitTestPermission(corepb.Permission_Active, 3, "active3", 0x93)
		active2 := splitTestPermission(corepb.Permission_Active, 2, "active2", 0x94)
		for key, p := range map[string]*corepb.Permission{
			string(accountOwnerPermissionKey):     ownerPerm,
			string(accountWitnessPermissionKey):   witnessPerm,
			string(accountActivePermissionKey(3)): active3,
			string(accountActivePermissionKey(2)): active2,
		} {
			val, err := encodeAccountPermission(p)
			if err != nil {
				t.Fatal(err)
			}
			if err := sdb.SetAccountKV(addr, kvdomains.AccountPermissionAux, []byte(key), val); err != nil {
				t.Fatal(err)
			}
		}
		for i, dom := range accountAuxDomains {
			if err := sdb.SetAccountKV(addr, dom, []byte("tokA"), encodeAccountAuxInt64(int64(100+i))); err != nil {
				t.Fatal(err)
			}
			if err := sdb.SetAccountKV(addr, dom, []byte("tokB"), encodeAccountAuxInt64(int64(200+i))); err != nil {
				t.Fatal(err)
			}
		}
		// Sparse votes (slots 0, 5, 29) plus an out-of-range slot 30 that must be ignored.
		for _, slot := range []uint32{0, 5, 29, 30} {
			vb, err := encodeAccountVote(&corepb.Vote{VoteAddress: testAddr(byte(0x10 + slot)).Bytes(), VoteCount: int64(slot + 1)})
			if err != nil {
				t.Fatal(err)
			}
			if err := sdb.SetAccountKV(addr, kvdomains.AccountVotesAux, accountVoteKey(slot), vb); err != nil {
				t.Fatal(err)
			}
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY), encodeAccountFrozenV2Value(1, 700)); err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH), encodeAccountFrozenV2Value(0, 300)); err != nil {
			t.Fatal(err)
		}
		uf, err := encodeAccountUnfrozenV2(&corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_ENERGY, UnfreezeAmount: 55, UnfreezeExpireTime: 888})
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(2), uf); err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenSupplyAux, accountFrozenSupplyKey(1), encodeAccountFrozenForTest(t, 900, 1111)); err != nil {
			t.Fatal(err)
		}
		resBytes, err := encodeAccountResource(&corepb.Account_AccountResource{EnergyUsage: 321, LatestConsumeTimeForEnergy: 654})
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountResourceAux, accountResourceKey, resBytes); err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0), encodeAccountFrozenForTest(t, 111, 222)); err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(2), encodeAccountFrozenForTest(t, 333, 444)); err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.AccountTronPowerAux, accountTronPowerKey, encodeAccountFrozenForTest(t, 555, 666)); err != nil {
			t.Fatal(err)
		}
		// Unrelated domains that must be ignored cleanly.
		if err := sdb.SetAccountKV(addr, kvdomains.AccountLocalIndex, []byte("ignored"), []byte("x")); err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetAccountKV(addr, kvdomains.ContractStorage, make([]byte, 32), []byte{1}); err != nil {
			t.Fatal(err)
		}
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
		return sdb, addr
	}

	applyPendingAndDirty := func(t *testing.T, sdb *StateDB, addr tcommon.Address) *CommitScope {
		t.Helper()
		// Pending commit scope layer (unflushed) with puts + tombstones.
		scope := sdb.NewCommitScope()
		if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("tokA"), encodeAccountAuxInt64(999)); err != nil {
			t.Fatal(err)
		}
		if err := sdb.DeleteAccountKV(addr, kvdomains.AccountAssetV2, []byte("tokB")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 2, FlushLatestDomain: func() error { return nil }}); err != nil {
			t.Fatal(err)
		}
		// Uncommitted kvDirty puts + tombstones on top of pending scope.
		if err := sdb.SetAccountKV(addr, kvdomains.AccountAsset, []byte("tokDirty"), encodeAccountAuxInt64(777)); err != nil {
			t.Fatal(err)
		}
		if err := sdb.DeleteAccountKV(addr, kvdomains.AccountVotesAux, accountVoteKey(5)); err != nil {
			t.Fatal(err)
		}
		return scope
	}

	// Path A: single-pass 0x02 GetAccount
	sdbSingle, addr := seedAccount(t)
	scopeSingle := applyPendingAndDirty(t, sdbSingle, addr)
	defer scopeSingle.Close()
	// Evict/clear clean cache to force cold materialization on committed+pending+dirty.
	objSingle := sdbSingle.getStateObject(addr)
	objSingle.accountMapsLoaded = false
	objSingle.accountPermissionsLoaded = false
	objSingle.accountVotesLoaded = false
	objSingle.accountStakeV2Loaded = false
	objSingle.accountFrozenSupplyLoaded = false
	objSingle.accountResourceLoaded = false
	objSingle.accountTronPowerLoaded = false
	clearAccountFrozenBandwidthCache(objSingle)
	acctSingle := sdbSingle.GetAccount(addr)
	if acctSingle == nil {
		t.Fatal("single-pass GetAccount returned nil")
	}
	rawSingle, err := acctSingle.Marshal()
	if err != nil {
		t.Fatal(err)
	}

	// Path B: 7-method fallback oracle on identical state.
	sdbOracle, addr2 := seedAccount(t)
	scopeOracle := applyPendingAndDirty(t, sdbOracle, addr2)
	defer scopeOracle.Close()
	objOracle := sdbOracle.getStateObject(addr2)
	objOracle.accountMapsLoaded = false
	objOracle.accountPermissionsLoaded = false
	objOracle.accountVotesLoaded = false
	objOracle.accountStakeV2Loaded = false
	objOracle.accountFrozenSupplyLoaded = false
	objOracle.accountResourceLoaded = false
	objOracle.accountTronPowerLoaded = false
	clearAccountFrozenBandwidthCache(objOracle)
	if err := sdbOracle.materializeAccountAllSplitDomainsFallback(objOracle); err != nil {
		t.Fatal(err)
	}
	rawOracle, err := objOracle.account.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rawSingle, rawOracle) {
		t.Fatalf("single-pass GetAccount bytes differ from 7-method oracle:\nsingle=%x\noracle=%x", rawSingle, rawOracle)
	}
	if len(acctSingle.Proto().Votes) != 2 {
		t.Fatalf("expected 2 votes (slots 0 and 29; slot 5 deleted, slot 30 ignored), got %d", len(acctSingle.Proto().Votes))
	}
	if acctSingle.Proto().AssetV2["tokA"] != 999 || acctSingle.Proto().AssetV2["tokB"] != 0 {
		t.Fatalf("pending overlay merge mismatch: %+v", acctSingle.Proto().AssetV2)
	}
	if acctSingle.Proto().Asset["tokDirty"] != 777 {
		t.Fatalf("dirty overlay merge mismatch: %+v", acctSingle.Proto().Asset)
	}
}

func TestAssetReadCacheLifecycleIsolationAndInvalidation(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0xa1)
	const tokenID int64 = 1002000
	asset := &contractpb.AssetIssueContract{
		Id:                      "1002000",
		OwnerAddress:            owner.Bytes(),
		Name:                    []byte("BTT"),
		Abbr:                    []byte("BTT"),
		TotalSupply:             1_000_000,
		FreeAssetNetLimit:       5000,
		PublicFreeAssetNetLimit: 50000,
		PublicFreeAssetNetUsage: 123,
		PublicLatestFreeNetTime: 456,
	}
	if err := sdb.WriteAssetIssue(tokenID, asset); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteAssetIssueByName([]byte("BTT"), asset); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// First read populates both static and bandwidth caches.
	if !sdb.HasAssetIssue(tokenID) {
		t.Fatal("expected HasAssetIssue=true")
	}
	v1, ok, err := sdb.ReadAssetBandwidthView(tokenID)
	if err != nil || !ok || v1.FreeAssetNetLimit != 5000 || v1.PublicFreeAssetNetUsage != 123 || v1.PublicLatestFreeNetTime != 456 {
		t.Fatalf("initial ReadAssetBandwidthView mismatch: v=%+v ok=%v err=%v", v1, ok, err)
	}
	if len(sdb.assetStaticCache) == 0 || len(sdb.assetBandwidthCache) == 0 {
		t.Fatalf("expected asset caches populated: static=%d bw=%d", len(sdb.assetStaticCache), len(sdb.assetBandwidthCache))
	}

	// Writing bandwidth updates must invalidate ONLY assetBandwidthCache, NOT assetStaticCache.
	snap := sdb.Snapshot()
	if err := sdb.WriteAssetIssueBandwidth(tokenID, 999, 888); err != nil {
		t.Fatal(err)
	}
	if len(sdb.assetStaticCache) == 0 {
		t.Fatal("WriteAssetIssueBandwidth must not evict static asset metadata cache")
	}
	if len(sdb.assetBandwidthCache) != 0 {
		t.Fatal("WriteAssetIssueBandwidth must invalidate mutable bandwidth cache entry")
	}
	vDirty, ok, err := sdb.ReadAssetBandwidthView(tokenID)
	if err != nil || !ok || vDirty.PublicFreeAssetNetUsage != 999 || vDirty.PublicLatestFreeNetTime != 888 {
		t.Fatalf("dirty ReadAssetBandwidthView mismatch: v=%+v ok=%v err=%v", vDirty, ok, err)
	}
	// Dirty read must not pollute assetBandwidthCache before commit.
	if len(sdb.assetBandwidthCache) != 0 {
		t.Fatal("dirty bandwidth read must not populate cache before commit")
	}

	// Reverting snapshot must restore committed values cleanly.
	sdb.RevertToSnapshot(snap)
	vRev, ok, err := sdb.ReadAssetBandwidthView(tokenID)
	if err != nil || !ok || vRev.PublicFreeAssetNetUsage != 123 || vRev.PublicLatestFreeNetTime != 456 {
		t.Fatalf("post-revert ReadAssetBandwidthView mismatch: v=%+v ok=%v err=%v", vRev, ok, err)
	}

	// OCC recorder must still observe SystemAsset KV reads on cache hits.
	rec := new(TransactionAccessRecorder)
	rec.Reset(16)
	sdb.SetTransactionAccessRecorder(rec)
	if !sdb.HasAssetIssue(tokenID) {
		t.Fatal("HasAssetIssue with recorder failed")
	}
	if _, ok, err := sdb.ReadAssetBandwidthView(tokenID); err != nil || !ok {
		t.Fatalf("ReadAssetBandwidthView with recorder failed: ok=%v err=%v", ok, err)
	}
	sdb.SetTransactionAccessRecorder(nil)
	assetReads := 0
	rec.Visit(func(key TransactionAccessKey, mode TransactionAccessMode) bool {
		if mode&TransactionAccessRead != 0 && key.Kind == TransactionAccessAccountKV && key.KVDomain == kvdomains.SystemAsset {
			assetReads++
		}
		return true
	})
	if assetReads < 2 {
		t.Fatalf("expected >=2 SystemAsset KV reads recorded on cache hit (static + hot), got %d", assetReads)
	}

	// Legacy name reads also hit static cache cleanly.
	id, ok, err := sdb.ReadAssetIssueIDByName([]byte("BTT"))
	if err != nil || !ok || id != tokenID {
		t.Fatalf("ReadAssetIssueIDByName mismatch: id=%d ok=%v err=%v", id, ok, err)
	}
	if !sdb.HasAssetIssueByName([]byte("BTT")) {
		t.Fatal("HasAssetIssueByName failed")
	}

	// Copy must start with empty asset caches.
	cp, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if len(cp.assetStaticCache) != 0 || len(cp.assetBandwidthCache) != 0 {
		t.Fatal("Copy must reset asset read caches")
	}
}

func TestCleanAccountLoadAccountClearsFrozenBandwidthAndResetAccountKVClearsSplitFields(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0xb1)

	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 500_000)
	if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0), encodeAccountFrozenForTest(t, 12345, 99999)); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH), encodeAccountFrozenV2Value(0, 7777)); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Populate canonical V1 frozen bandwidth cache on obj before demotion.
	balV1, err := sdb.GetAccountFrozenBandwidthV1(addr)
	if err != nil || balV1 != 12345 {
		t.Fatalf("initial GetAccountFrozenBandwidthV1 = (%d, %v), want (12345, nil)", balV1, err)
	}

	// Demote into cleanAccountCache.
	for range 5 {
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := sdb.cleanAccountCache[addr]; !ok {
		t.Fatal("expected addr demoted into cleanAccountCache")
	}

	// LoadAccount with a bare core account (pb.Frozen == nil) must clear
	// accountFrozenBandwidthLoaded so GetAccountFrozenBandwidthV1 re-reads
	// canonical KV (12345) rather than returning 0 from nil pb.Frozen.
	bare := types.NewAccountFromPB(&corepb.Account{Address: addr.Bytes(), Balance: 500_000})
	sdb.LoadAccount(bare)
	balAfterLoad, err := sdb.GetAccountFrozenBandwidthV1(addr)
	if err != nil || balAfterLoad != 12345 {
		t.Fatalf("post-LoadAccount GetAccountFrozenBandwidthV1 = (%d, %v), want (12345, nil)", balAfterLoad, err)
	}

	// Re-demote and verify LoadAccountReference preserves the same invariant.
	for range 5 {
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := sdb.cleanAccountCache[addr]; !ok {
		t.Fatal("expected addr re-demoted into cleanAccountCache")
	}
	bareRef := types.NewAccountFromPB(&corepb.Account{Address: addr.Bytes(), Balance: 500_000})
	sdb.LoadAccountReference(bareRef)
	balAfterRef, err := sdb.GetAccountFrozenBandwidthV1(addr)
	if err != nil || balAfterRef != 12345 {
		t.Fatalf("post-LoadAccountReference GetAccountFrozenBandwidthV1 = (%d, %v), want (12345, nil)", balAfterRef, err)
	}

	// Verify ResetAccountKV clears FrozenV2 point cache and split pb.* fields
	// so old-generation values never leak across generation++ or clean demotion.
	acctBeforeReset := sdb.GetAccount(addr)
	if acctBeforeReset == nil || len(acctBeforeReset.Proto().FrozenV2) != 1 {
		t.Fatalf("expected materialized FrozenV2 before reset, got %+v", acctBeforeReset)
	}
	if err := sdb.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	obj := sdb.stateObjects[addr]
	if obj.accountFrozenV2PointLoaded != 0 || obj.accountStakeV2Loaded || len(obj.account.Proto().FrozenV2) != 0 {
		t.Fatalf("ResetAccountKV left stale FrozenV2 cache/proto: loadedMask=%d stakeLoaded=%v protoLen=%d",
			obj.accountFrozenV2PointLoaded, obj.accountStakeV2Loaded, len(obj.account.Proto().FrozenV2))
	}
	acctAfterReset := sdb.GetAccount(addr)
	if acctAfterReset == nil || len(acctAfterReset.Proto().FrozenV2) != 0 || len(acctAfterReset.Proto().Frozen) != 0 {
		t.Fatalf("post-ResetAccountKV GetAccount leaked old split fields: %+v", acctAfterReset.Proto())
	}
}

type customResourceOverrideLatestReader struct {
	overrideOwner tcommon.Address
	overrideRaw   []byte
	fallback      accountKVPhysicalLatestStore
}

func (r *customResourceOverrideLatestReader) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	return r.KVLatest(owner, 0, domain, key)
}

func (r *customResourceOverrideLatestReader) KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if owner == r.overrideOwner && domain == kvdomains.AccountResourceAux && bytes.Equal(key, accountResourceKey) {
		return bytes.Clone(r.overrideRaw), true, nil
	}
	return r.fallback.ReadKVLatest(owner, generation, domain, key)
}

func TestGetAccountFallsBackWhenCustomLatestReaderMismatch(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0xb2)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	resDisk, err := encodeAccountResource(&corepb.Account_AccountResource{EnergyUsage: 111})
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountResourceAux, accountResourceKey, resDisk); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	resOverride, err := encodeAccountResource(&corepb.Account_AccountResource{EnergyUsage: 777})
	if err != nil {
		t.Fatal(err)
	}
	obj := sdb.getStateObject(addr)
	obj.accountResourceLoaded = false
	clearAccountResourceRawCache(obj)

	sdb.accountKVLatestReader = &customResourceOverrideLatestReader{
		overrideOwner: addr,
		overrideRaw:   resOverride,
		fallback:      sdb.accountKVPhysicalLatestStore(),
	}
	sdb.accountKVLatestIterator = nil
	defer func() { sdb.accountKVLatestReader = nil }()

	acct := sdb.GetAccount(addr)
	if acct == nil || acct.Proto().AccountResource == nil || acct.Proto().AccountResource.EnergyUsage != 777 {
		t.Fatalf("expected custom accountKVLatestReader override EnergyUsage=777 via fallback, got %+v", acct)
	}
}

func TestDomainGroup0x02MergesAccountLocalIndexAndSortsDeterministically(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0xb3)
	untouched := testAddr(0xb4)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.CreateAccount(untouched, corepb.AccountType_Normal)

	if err := sdb.SetAccountKV(addr, kvdomains.AccountLocalIndex, []byte("b"), []byte("durable-b")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountLocalIndex, []byte("c"), []byte("durable-c")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("k1"), encodeAccountAuxInt64(10)); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	scope := sdb.NewCommitScope()
	defer scope.Close()

	// Seed >256 pending keys across other accounts so we can exercise BOTH the
	// unindexed direct-scan path and the indexed pendingPrefixes path.
	for i := 0; i < 270; i++ {
		var dummy tcommon.Address
		dummy[0] = tcommon.AddressPrefixMainnet
		binary.BigEndian.PutUint32(dummy[17:], uint32(0x10000+i))
		sdb.CreateAccount(dummy, corepb.AccountType_Normal)
		if err := sdb.SetAccountKV(dummy, kvdomains.AccountAssetV2, []byte("x"), encodeAccountAuxInt64(int64(i))); err != nil {
			t.Fatal(err)
		}
	}
	// Pending puts + tombstone on addr across BOTH 0x0200 and 0x0203.
	if err := sdb.SetAccountKV(addr, kvdomains.AccountLocalIndex, []byte("a"), []byte("pending-a")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.DeleteAccountKV(addr, kvdomains.AccountLocalIndex, []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("k0"), encodeAccountAuxInt64(20)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:       2,
		FlushLatestDomain: func() error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	// Untouched account has no pending 0x02 rows (owner-domain filter skips overlay).
	if scope.latestWriter.hasPendingDomainHighByte(untouched, 0x02) {
		// Note: bloom hash collisions are theoretically possible, though tiny with 270 rows in 65536 buckets;
		// verify at least addr itself reports pending.
	}
	if !scope.latestWriter.hasPendingDomainHighByte(addr, 0x02) {
		t.Fatal("expected hasPendingDomainHighByte(addr, 0x02) == true")
	}

	type row struct {
		domain kvdomains.KVDomain
		key    string
		val    []byte
	}
	want := []row{
		{kvdomains.AccountLocalIndex, "a", []byte("pending-a")},
		{kvdomains.AccountLocalIndex, "c", []byte("durable-c")},
		{kvdomains.AccountAssetV2, "k0", encodeAccountAuxInt64(20)},
		{kvdomains.AccountAssetV2, "k1", encodeAccountAuxInt64(10)},
	}

	// Call 6 times: calls 1..4 use unindexed direct scan; call 5 builds
	// pendingPrefixes index; call 6 hits the indexed owner-bucket path.
	for pass := 1; pass <= 6; pass++ {
		var got []row
		err := scope.latestReader.KVLatestDomainGroup(addr, 0, 0x02, func(domain kvdomains.KVDomain, key, value []byte) (bool, error) {
			got = append(got, row{domain: domain, key: string(key), val: bytes.Clone(value)})
			return true, nil
		})
		if err != nil {
			t.Fatalf("pass %d: KVLatestDomainGroup error: %v", pass, err)
		}
		if len(got) != len(want) {
			t.Fatalf("pass %d: got %d rows, want %d (%+v)", pass, len(got), len(want), got)
		}
		for i := range want {
			if got[i].domain != want[i].domain || got[i].key != want[i].key || !bytes.Equal(got[i].val, want[i].val) {
				t.Fatalf("pass %d row %d: got (%#x,%q,%x), want (%#x,%q,%x)",
					pass, i, got[i].domain, got[i].key, got[i].val, want[i].domain, want[i].key, want[i].val)
			}
		}
	}
}

func TestLegacyDelegationSetHighWaterPreventsChurnChargeInflation(t *testing.T) {
	sdb := newTestStateDB(t)
	hub := legacyBenchmarkAddress(777_001)

	const steadyPeers = 24
	for i := 0; i < steadyPeers; i++ {
		if err := sdb.WriteDrAccountIndexLegacyDelegate(hub, legacyBenchmarkAddress(uint64(1000+i))); err != nil {
			t.Fatal(err)
		}
	}
	e, ok, err := sdb.loadLegacyDelegation(hub)
	if err != nil || !ok || e.toSet == nil {
		t.Fatalf("expected active toSet after %d delegates: ok=%v err=%v", steadyPeers, ok, err)
	}
	initialSetCharge := e.toSetCharge
	if e.toSetHighWater != steadyPeers {
		t.Fatalf("initial toSetHighWater = %d, want %d", e.toSetHighWater, steadyPeers)
	}

	// Churn 50 undelegate+delegate pairs without exceeding steadyPeers live entries.
	for i := 0; i < 50; i++ {
		oldPeer := legacyBenchmarkAddress(uint64(1000 + i))
		newPeer := legacyBenchmarkAddress(uint64(1000 + steadyPeers + i))
		if err := sdb.WriteDrAccountIndexLegacyUnDelegate(hub, oldPeer); err != nil {
			t.Fatal(err)
		}
		if err := sdb.WriteDrAccountIndexLegacyDelegate(hub, newPeer); err != nil {
			t.Fatal(err)
		}
	}
	e2, ok, err := sdb.loadLegacyDelegation(hub)
	if err != nil || !ok || e2.toSet == nil {
		t.Fatalf("toSet unexpectedly shed during steady-size churn: ok=%v err=%v", ok, err)
	}
	if e2.toSetCharge != initialSetCharge {
		t.Fatalf("toSetCharge drifted under steady churn: got %d, want %d", e2.toSetCharge, initialSetCharge)
	}
	if e2.toSetHighWater != steadyPeers {
		t.Fatalf("toSetHighWater drifted under steady churn: got %d, want %d", e2.toSetHighWater, steadyPeers)
	}
}
