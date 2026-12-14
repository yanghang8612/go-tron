package state

import (
	"bytes"
	"strconv"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func splitTestPermission(kind corepb.Permission_PermissionType, id int32, name string, marker byte) *corepb.Permission {
	return &corepb.Permission{
		Type:           kind,
		Id:             id,
		PermissionName: name,
		Threshold:      1,
		Keys: []*corepb.Key{{
			Address: []byte{0x41, marker},
			Weight:  1,
		}},
	}
}

func TestAccountPermissionsPersistOutsideAccountEnvelope(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x92)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner := splitTestPermission(corepb.Permission_Owner, 0, "owner", 0x01)
	witness := splitTestPermission(corepb.Permission_Witness, 1, "witness", 0x02)
	active2 := splitTestPermission(corepb.Permission_Active, 2, "active-2", 0x03)
	active3 := splitTestPermission(corepb.Permission_Active, 3, "active-3", 0x04)
	sdb.SetPermissions(addr, owner, witness, []*corepb.Permission{active3, active2})

	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	raw, ok, err := rawdb.ReadStateAccountLatest(sdb.db.DiskDB(), addr)
	if err != nil || !ok {
		t.Fatalf("read account latest: ok=%v err=%v", ok, err)
	}
	envelope, err := DecodeStateAccountV3(raw)
	if err != nil {
		t.Fatal(err)
	}
	stored := decodeStoredAccountCore(t, envelope, addr)
	if stored.OwnerPermission != nil || stored.WitnessPermission != nil || len(stored.ActivePermission) != 0 {
		t.Fatalf("split permissions leaked into account envelope: %+v", &stored)
	}

	for _, test := range []struct {
		key  []byte
		want *corepb.Permission
	}{
		{accountOwnerPermissionKey, owner},
		{accountWitnessPermissionKey, witness},
		{accountActivePermissionKey(2), active2},
		{accountActivePermissionKey(3), active3},
	} {
		value, exists, readErr := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.AccountPermissionAux, test.key)
		if readErr != nil || !exists {
			t.Fatalf("read permission row %x: exists=%v err=%v", test.key, exists, readErr)
		}
		got, err := decodeAccountPermissionValue(value)
		if err != nil {
			t.Fatalf("decode permission row %x: %v", test.key, err)
		}
		if !proto.Equal(got, test.want) {
			t.Fatalf("permission row %x = %+v, want %+v", test.key, got, test.want)
		}
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	account := reopened.GetAccount(addr)
	if account == nil || !proto.Equal(account.OwnerPermission(), owner) || !proto.Equal(account.WitnessPermission(), witness) {
		t.Fatalf("materialized singleton permissions = %+v", account)
	}
	actives := account.ActivePermission()
	if len(actives) != 2 || actives[0].GetId() != 2 || actives[1].GetId() != 3 || !proto.Equal(actives[0], active2) || !proto.Equal(actives[1], active3) {
		t.Fatalf("materialized active permissions = %+v", actives)
	}
}

func TestAccountPermissionByIDDoesNotMaterializeSplitAccount(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x96)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner := splitTestPermission(corepb.Permission_Owner, 0, "owner", 0x41)
	witness := splitTestPermission(corepb.Permission_Witness, 1, "witness", 0x42)
	active := splitTestPermission(corepb.Permission_Active, 3, "active-3", 0x43)
	sdb.SetPermissions(addr, owner, witness, []*corepb.Permission{active})
	if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("1000001"), encodeAccountAuxInt64(99)); err != nil {
		t.Fatal(err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		id   int32
		want *corepb.Permission
	}{
		{id: 0, want: owner},
		{id: 1, want: witness},
		{id: 3, want: active},
		{id: 4, want: nil},
	} {
		got, lookupErr := reopened.AccountPermissionByID(addr, test.id)
		if lookupErr != nil {
			t.Fatalf("permission %d: %v", test.id, lookupErr)
		}
		if !proto.Equal(got, test.want) {
			t.Fatalf("permission %d = %+v, want %+v", test.id, got, test.want)
		}
	}
	obj := reopened.getStateObject(addr)
	if obj == nil {
		t.Fatal("account missing after permission lookup")
	}
	if obj.accountPermissionsLoaded || obj.accountMapsLoaded {
		t.Fatalf("point lookup materialized split account: permissions=%v maps=%v", obj.accountPermissionsLoaded, obj.accountMapsLoaded)
	}
	if pb := obj.account.Proto(); pb.OwnerPermission != nil || pb.WitnessPermission != nil || len(pb.ActivePermission) != 0 || len(pb.AssetV2) != 0 {
		t.Fatalf("point lookup populated account proto: %+v", pb)
	}
}

func TestAccountPermissionByIDCachesPointReadAndInvalidates(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x9a)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner1 := splitTestPermission(corepb.Permission_Owner, 0, "owner-1", 0x61)
	owner2 := splitTestPermission(corepb.Permission_Owner, 0, "owner-2", 0x62)
	sdb.SetPermissions(addr, owner1, nil, nil)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	index := &countingKVIndexStore{KeyValueStore: reopened.db.DiskDB()}
	reopened.SetAccountKVIndexStore(index)
	first, err := reopened.AccountPermissionByID(addr, 0)
	if err != nil || !proto.Equal(first, owner1) {
		t.Fatalf("first owner lookup = %+v err=%v", first, err)
	}
	second, err := reopened.AccountPermissionByID(addr, 0)
	if err != nil || second != first {
		t.Fatalf("cached owner lookup = %+v err=%v, want same pointer", second, err)
	}
	if got := index.getsByDomain[kvdomains.AccountPermissionAux]; got != 1 {
		t.Fatalf("two owner lookups read permission row %d times, want 1", got)
	}
	if _, err := reopened.Commit(); err != nil {
		t.Fatal(err)
	}
	third, err := reopened.AccountPermissionByID(addr, 0)
	if err != nil || third != first {
		t.Fatalf("adjacent-block cached owner lookup = %+v err=%v, want same pointer", third, err)
	}
	if got := index.getsByDomain[kvdomains.AccountPermissionAux]; got != 1 {
		t.Fatalf("adjacent-block owner lookup read permission row %d times, want 1", got)
	}

	snapshot := reopened.Snapshot()
	reopened.SetPermissions(addr, owner2, nil, nil)
	updated, err := reopened.AccountPermissionByID(addr, 0)
	if err != nil || !proto.Equal(updated, owner2) || updated == first {
		t.Fatalf("owner after permission write = %+v err=%v", updated, err)
	}
	reopened.RevertToSnapshot(snapshot)
	reverted, err := reopened.AccountPermissionByID(addr, 0)
	if err != nil || !proto.Equal(reverted, owner1) || reverted == first {
		t.Fatalf("owner after permission revert = %+v err=%v", reverted, err)
	}

	missing1, err := reopened.AccountPermissionByID(addr, 9)
	if err != nil || missing1 != nil {
		t.Fatalf("first missing lookup = %+v err=%v", missing1, err)
	}
	readsAfterMissing := index.getsByDomain[kvdomains.AccountPermissionAux]
	missing2, err := reopened.AccountPermissionByID(addr, 9)
	if err != nil || missing2 != nil {
		t.Fatalf("cached missing lookup = %+v err=%v", missing2, err)
	}
	if got := index.getsByDomain[kvdomains.AccountPermissionAux]; got != readsAfterMissing {
		t.Fatalf("cached missing lookup added durable read: got %d want %d", got, readsAfterMissing)
	}
}

func TestAccountPermissionOrMissing(t *testing.T) {
	sdb := newTestStateDB(t)
	missingAddr := testAddr(0x81)
	if perm, exists, err := sdb.AccountPermissionOrMissing(missingAddr, 0); err != nil || exists || perm != nil {
		t.Fatalf("missing account = (%v, %t, %v), want (nil, false, nil)", perm, exists, err)
	}

	addr := testAddr(0x82)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner := splitTestPermission(corepb.Permission_Owner, 0, "owner", 0x51)
	active := splitTestPermission(corepb.Permission_Active, 2, "active", 0x52)
	sdb.SetPermissions(addr, owner, nil, []*corepb.Permission{active})
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if perm, exists, err := reopened.AccountPermissionOrMissing(addr, -1); err != nil || !exists || perm != nil {
		t.Fatalf("invalid permission id = (%v, %t, %v), want (nil, true, nil)", perm, exists, err)
	}
	if perm, exists, err := reopened.AccountPermissionOrMissing(addr, 9); err != nil || !exists || perm != nil {
		t.Fatalf("absent permission row = (%v, %t, %v), want (nil, true, nil)", perm, exists, err)
	}
	if perm, exists, err := reopened.AccountPermissionOrMissing(addr, 0); err != nil || !exists || !proto.Equal(perm, owner) {
		t.Fatalf("point owner = (%+v, %t, %v), want owner", perm, exists, err)
	}
	if perm, exists, err := reopened.AccountPermissionOrMissing(addr, 0); err != nil || !exists || !proto.Equal(perm, owner) {
		t.Fatalf("cached point owner = (%+v, %t, %v), want owner", perm, exists, err)
	}
	if acc := reopened.GetAccount(addr); acc == nil {
		t.Fatal("expected account after GetAccount")
	}
	if perm, exists, err := reopened.AccountPermissionOrMissing(addr, 2); err != nil || !exists || !proto.Equal(perm, active) {
		t.Fatalf("materialized active = (%+v, %t, %v), want active", perm, exists, err)
	}
	reopened.DeleteAccount(addr)
	if perm, exists, err := reopened.AccountPermissionOrMissing(addr, 0); err != nil || exists || perm != nil {
		t.Fatalf("deleted account = (%v, %t, %v), want (nil, false, nil)", perm, exists, err)
	}
}

func TestWitnessPermissionAddressCachesPointReadAndInvalidates(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x98)
	delegated1 := testAddr(0xa1)
	delegated2 := testAddr(0xa2)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	witness1 := splitTestPermission(corepb.Permission_Witness, 1, "witness-1", 0xa1)
	witness1.Keys[0].Address = delegated1.Bytes()
	sdb.SetPermissions(addr, nil, witness1, nil)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	index := &countingKVIndexStore{KeyValueStore: reopened.db.DiskDB()}
	reopened.SetAccountKVIndexStore(index)

	for i := 0; i < 2; i++ {
		if got := reopened.WitnessPermissionAddress(addr); got != delegated1 {
			t.Fatalf("cached signer lookup %d = %x, want %x", i, got, delegated1)
		}
	}
	if got := index.getsByDomain[kvdomains.AccountPermissionAux]; got != 1 {
		t.Fatalf("two signer lookups read permission row %d times, want 1", got)
	}
	obj := reopened.getStateObject(addr)
	if obj == nil || !obj.witnessPermissionSignerLoaded || obj.accountPermissionsLoaded {
		t.Fatalf("point cache state = obj:%v signerLoaded:%v permissionsLoaded:%v", obj != nil, obj != nil && obj.witnessPermissionSignerLoaded, obj != nil && obj.accountPermissionsLoaded)
	}

	snapshot := reopened.Snapshot()
	witness2 := splitTestPermission(corepb.Permission_Witness, 1, "witness-2", 0xa2)
	witness2.Keys[0].Address = delegated2.Bytes()
	reopened.SetPermissions(addr, nil, witness2, nil)
	if got := reopened.WitnessPermissionAddress(addr); got != delegated2 {
		t.Fatalf("signer after permission write = %x, want %x", got, delegated2)
	}
	reopened.RevertToSnapshot(snapshot)
	if got := reopened.WitnessPermissionAddress(addr); got != delegated1 {
		t.Fatalf("signer after permission revert = %x, want %x", got, delegated1)
	}

	resetSnapshot := reopened.Snapshot()
	if err := reopened.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if got := reopened.WitnessPermissionAddress(addr); got != addr {
		t.Fatalf("signer after KV generation reset = %x, want fallback %x", got, addr)
	}
	reopened.RevertToSnapshot(resetSnapshot)
	if got := reopened.WitnessPermissionAddress(addr); got != delegated1 {
		t.Fatalf("signer after generation revert = %x, want %x", got, delegated1)
	}
}

func TestAccountPermissionsSnapshotRevertInvalidatesMaterializedCache(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x93)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner1 := splitTestPermission(corepb.Permission_Owner, 0, "owner-1", 0x11)
	owner2 := splitTestPermission(corepb.Permission_Owner, 0, "owner-2", 0x12)
	active2 := splitTestPermission(corepb.Permission_Active, 2, "active-2", 0x13)
	active3 := splitTestPermission(corepb.Permission_Active, 3, "active-3", 0x14)
	sdb.SetPermissions(addr, owner1, nil, []*corepb.Permission{active2})
	if got := sdb.GetAccount(addr); got == nil || !proto.Equal(got.OwnerPermission(), owner1) {
		t.Fatalf("initial permissions = %+v", got)
	}

	snapshot := sdb.Snapshot()
	sdb.SetPermissions(addr, owner2, nil, []*corepb.Permission{active3})
	if got := sdb.GetAccount(addr); got == nil || !proto.Equal(got.OwnerPermission(), owner2) || len(got.ActivePermission()) != 1 || got.ActivePermission()[0].GetId() != 3 {
		t.Fatalf("updated permissions = %+v", got)
	}
	sdb.RevertToSnapshot(snapshot)

	got := sdb.GetAccount(addr)
	if got == nil || !proto.Equal(got.OwnerPermission(), owner1) || got.WitnessPermission() != nil {
		t.Fatalf("permissions after revert = %+v", got)
	}
	if actives := got.ActivePermission(); len(actives) != 1 || !proto.Equal(actives[0], active2) {
		t.Fatalf("active permissions after revert = %+v", actives)
	}
}

func TestAccountPermissionsReplaceRemovesStaleActiveRows(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x95)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner := splitTestPermission(corepb.Permission_Owner, 0, "owner", 0x31)
	active2 := splitTestPermission(corepb.Permission_Active, 2, "active-2", 0x32)
	active3 := splitTestPermission(corepb.Permission_Active, 3, "active-3", 0x33)
	sdb.SetPermissions(addr, owner, nil, []*corepb.Permission{active2, active3})
	root1, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root1, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	active3Updated := splitTestPermission(corepb.Permission_Active, 3, "active-3-updated", 0x34)
	reopened.SetPermissions(addr, owner, nil, []*corepb.Permission{active3Updated})
	root2, err := reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if _, exists, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.AccountPermissionAux, accountActivePermissionKey(2)); err != nil || exists {
		t.Fatalf("removed active permission still stored: exists=%v err=%v", exists, err)
	}

	reopenedAgain, err := New(root2, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	account := reopenedAgain.GetAccount(addr)
	if account == nil {
		t.Fatal("account missing after permission replacement")
	}
	if actives := account.ActivePermission(); len(actives) != 1 || !proto.Equal(actives[0], active3Updated) {
		t.Fatalf("active permissions after replacement = %+v", actives)
	}
}

func TestApplyDefaultPermissionsCreatedOverwritesDirtyAndReverts(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x9b)
	dp := NewDynamicProperties()
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner := splitTestPermission(corepb.Permission_Owner, 0, "custom-owner", 0x71)
	witness := splitTestPermission(corepb.Permission_Witness, 1, "custom-witness", 0x72)
	active2 := splitTestPermission(corepb.Permission_Active, 2, "custom-active-2", 0x73)
	active3 := splitTestPermission(corepb.Permission_Active, 3, "custom-active-3", 0x74)
	sdb.SetPermissions(addr, owner, witness, []*corepb.Permission{active2, active3})
	snapshot := sdb.Snapshot()

	sdb.ApplyDefaultAccountPermissions(addr, dp)
	got := sdb.GetAccount(addr)
	if got == nil || got.OwnerPermission().GetPermissionName() != "owner" || got.WitnessPermission() != nil {
		t.Fatalf("default singleton permissions = %+v", got)
	}
	if actives := got.ActivePermission(); len(actives) != 1 || actives[0].GetId() != 2 || actives[0].GetPermissionName() != "active" {
		t.Fatalf("default active permissions = %+v", actives)
	}

	sdb.RevertToSnapshot(snapshot)
	got = sdb.GetAccount(addr)
	if got == nil || !proto.Equal(got.OwnerPermission(), owner) || !proto.Equal(got.WitnessPermission(), witness) {
		t.Fatalf("reverted singleton permissions = %+v", got)
	}
	if actives := got.ActivePermission(); len(actives) != 2 || !proto.Equal(actives[0], active2) || !proto.Equal(actives[1], active3) {
		t.Fatalf("reverted active permissions = %+v", actives)
	}
}

func TestApplyDefaultPermissionsRecreatedGenerationDoesNotLeak(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x9c)
	dp := NewDynamicProperties()
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	oldOwner := splitTestPermission(corepb.Permission_Owner, 0, "old-owner", 0x81)
	oldActive := splitTestPermission(corepb.Permission_Active, 3, "old-active", 0x82)
	sdb.SetPermissions(addr, oldOwner, nil, []*corepb.Permission{oldActive})
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	reopened.DeleteAccount(addr)
	root, err = reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	reopened.CreateAccount(addr, corepb.AccountType_Normal)
	obj := reopened.getStateObject(addr)
	if obj == nil || !obj.created || obj.accountKVGeneration != 1 {
		t.Fatalf("recreated object = %+v", obj)
	}
	reopened.ApplyDefaultAccountPermissions(addr, dp)
	root, err = reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	got := reopened.GetAccount(addr)
	if got == nil || got.OwnerPermission().GetPermissionName() != "owner" {
		t.Fatalf("recreated singleton permissions = %+v", got)
	}
	if actives := got.ActivePermission(); len(actives) != 1 || actives[0].GetId() != 2 {
		t.Fatalf("old generation leaked into recreated account: %+v", actives)
	}
}

func BenchmarkAccountPermissionLookup(b *testing.B) {
	diskdb := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(diskdb)
	sdb, err := New(tcommon.Hash(ethtypes.EmptyRootHash), db)
	if err != nil {
		b.Fatal(err)
	}
	addr := testAddr(0x97)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	owner := splitTestPermission(corepb.Permission_Owner, 0, "owner", 0x51)
	witness := splitTestPermission(corepb.Permission_Witness, 1, "witness", 0x52)
	sdb.SetPermissions(addr, owner, witness, nil)
	for i := 0; i < 128; i++ {
		key := []byte(strconv.Itoa(1_000_000 + i))
		if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, key, encodeAccountAuxInt64(int64(i+1))); err != nil {
			b.Fatal(err)
		}
	}
	root, err := sdb.Commit()
	if err != nil {
		b.Fatal(err)
	}

	b.Run("point-read", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			view, err := New(root, db)
			if err != nil {
				b.Fatal(err)
			}
			permission, err := view.AccountPermissionByID(addr, 0)
			if err != nil || permission == nil {
				b.Fatalf("permission lookup: permission=%+v err=%v", permission, err)
			}
		}
	})
	b.Run("short-lived-point-read", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			view, err := New(root, db)
			if err != nil {
				b.Fatal(err)
			}
			view.SetShortLivedReadView()
			permission, err := view.AccountPermissionByID(addr, 0)
			if err != nil || permission == nil {
				b.Fatalf("permission lookup: permission=%+v err=%v", permission, err)
			}
		}
	})
	b.Run("multi-block-long-lived", func(b *testing.B) {
		multiDisk := ethrawdb.NewMemoryDatabase()
		multiDB := NewDatabase(multiDisk)
		seed, err := New(tcommon.Hash(ethtypes.EmptyRootHash), multiDB)
		if err != nil {
			b.Fatal(err)
		}
		const accountCount = 64
		addrs := make([]tcommon.Address, accountCount)
		for i := range addrs {
			a := tcommon.Address{0x41, 0xaa, byte(i)}
			addrs[i] = a
			seed.CreateAccount(a, corepb.AccountType_Normal)
			if i%2 == 0 {
				seed.SetPermissions(a, splitTestPermission(corepb.Permission_Owner, 0, "owner", byte(i+1)), nil, nil)
			}
		}
		multiRoot, err := seed.Commit()
		if err != nil {
			b.Fatal(err)
		}
		longLived, err := New(multiRoot, multiDB)
		if err != nil {
			b.Fatal(err)
		}
		// Warm the 2-generation permission cache and advance past the 4-block
		// stateObject eviction window so steady-state lookups exercise the
		// cross-block cache across blocks.
		for _, a := range addrs {
			if _, _, err := longLived.AccountPermissionOrMissing(a, 0); err != nil {
				b.Fatal(err)
			}
		}
		for range 6 {
			if _, err := longLived.Commit(); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			a := addrs[i&(accountCount-1)]
			if _, exists, err := longLived.AccountPermissionOrMissing(a, 0); err != nil || !exists {
				b.Fatalf("multi-block lookup failed: exists=%v err=%v", exists, err)
			}
		}
	})
	b.Run("full-account", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			view, err := New(root, db)
			if err != nil {
				b.Fatal(err)
			}
			if account := view.GetAccount(addr); account == nil || account.OwnerPermission() == nil {
				b.Fatal("account permission missing")
			}
		}
	})
	b.Run("cached-witness-signer", func(b *testing.B) {
		view, err := New(root, db)
		if err != nil {
			b.Fatal(err)
		}
		want := tcommon.BytesToAddress(witness.Keys[0].Address)
		if got := view.WitnessPermissionAddress(addr); got != want {
			b.Fatalf("warm signer lookup = %x, want %x", got, want)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if got := view.WitnessPermissionAddress(addr); got != want {
				b.Fatalf("cached signer lookup = %x, want %x", got, want)
			}
		}
	})
	b.Run("cached-point-read", func(b *testing.B) {
		view, err := New(root, db)
		if err != nil {
			b.Fatal(err)
		}
		if permission, err := view.AccountPermissionByID(addr, 0); err != nil || permission == nil {
			b.Fatalf("warm permission lookup: permission=%+v err=%v", permission, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if permission, err := view.AccountPermissionByID(addr, 0); err != nil || permission == nil {
				b.Fatalf("cached permission lookup: permission=%+v err=%v", permission, err)
			}
		}
	})
}

var benchmarkDecodedAccountPermission *corepb.Permission

func BenchmarkDecodeAccountPermissionRow(b *testing.B) {
	for _, fixture := range []struct {
		name       string
		permission *corepb.Permission
	}{
		{name: "owner-one-key", permission: splitTestPermission(corepb.Permission_Owner, 0, "owner", 0x71)},
		{name: "active-one-key", permission: func() *corepb.Permission {
			permission := splitTestPermission(corepb.Permission_Active, 2, "active", 0x72)
			permission.Operations = make([]byte, 32)
			return permission
		}()},
		{name: "active-four-keys", permission: func() *corepb.Permission {
			permission := splitTestPermission(corepb.Permission_Active, 2, "active", 0x73)
			permission.Operations = make([]byte, 32)
			for i := 1; i < 4; i++ {
				permission.Keys = append(permission.Keys, &corepb.Key{Address: []byte{0x41, byte(0x73 + i)}, Weight: 1})
			}
			return permission
		}()},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			value, err := encodeAccountPermission(fixture.permission)
			if err != nil {
				b.Fatal(err)
			}
			key := accountOwnerPermissionKey
			if fixture.permission.Id >= 2 {
				key = accountActivePermissionKey(fixture.permission.Id)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				permission, _, err := decodeAccountPermissionRow(key, value)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkDecodedAccountPermission = permission
			}
		})
	}
}

func TestDecodeAccountPermissionRowOwnsBytes(t *testing.T) {
	permission := splitTestPermission(corepb.Permission_Active, 2, "active-arena", 0x84)
	permission.Operations = bytes.Repeat([]byte{0xa5}, 32)
	permission.Keys[0].Address = append([]byte{0x41}, bytes.Repeat([]byte{0x84}, 20)...)
	permission.Keys = append(permission.Keys, &corepb.Key{
		Address: append([]byte{0x41}, bytes.Repeat([]byte{0x85}, 20)...),
		Weight:  2,
	})
	permission.Keys[1].ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 7))
	permission.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 100, protowire.BytesType), []byte("future")))

	raw, err := encodeAccountPermission(permission)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := decodeAccountPermissionRow(accountActivePermissionKey(2), raw)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, permission) {
		t.Fatalf("decoded permission mismatch\n got: %v\nwant: %v", got, permission)
	}
	for index := range raw {
		raw[index] ^= 0xff
	}
	if got.PermissionName != permission.PermissionName || !bytes.Equal(got.Operations, permission.Operations) || !bytes.Equal(got.Keys[0].Address, permission.Keys[0].Address) {
		t.Fatal("decoded permission aliases the rooted-state input buffer")
	}
}

func TestDefaultPermissionMissCacheSurvivesEvictionAndInvalidates(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	root := tcommon.Hash(ethtypes.EmptyRootHash)

	addr := tcommon.Address{0: 0x41, 20: 0x91}
	sdb, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	sdb.GetOrCreateAccount(addr)
	sdb.AddBalance(addr, 1000)
	root, err = sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Open a fresh StateDB over committed state (mirrors production sync).
	sdb, err = New(root, db)
	if err != nil {
		t.Fatal(err)
	}

	// First lookups populate defaultPermissionMissCache for id=0 and id=2.
	for _, id := range []int32{0, 2} {
		perm, exists, err := sdb.AccountPermissionOrMissing(addr, id)
		if err != nil || !exists || perm != nil {
			t.Fatalf("initial id=%d: perm=%v exists=%v err=%v", id, perm, exists, err)
		}
		if _, ok := sdb.defaultPermissionMissCache[accountPermissionMissKey{addr: addr, id: id}]; !ok {
			t.Fatalf("expected defaultPermissionMissCache entry for id=%d", id)
		}
	}

	// Evict addr across >4 empty block commits; cache must survive.
	for range 6 {
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if _, present := sdb.stateObjects[addr]; present {
		t.Fatal("expected addr stateObject to be evicted after 6 empty commits")
	}
	if len(sdb.defaultPermissionMissCache) != 2 {
		t.Fatalf("expected defaultPermissionMissCache to survive eviction, len=%d", len(sdb.defaultPermissionMissCache))
	}

	// OCC recorder must still record the AccountPermissionAux read on a cache hit.
	var rec TransactionAccessRecorder
	rec.Reset(8)
	sdb.SetTransactionAccessRecorder(&rec)
	perm, exists, err := sdb.AccountPermissionOrMissing(addr, 0)
	sdb.SetTransactionAccessRecorder(nil)
	if err != nil || !exists || perm != nil {
		t.Fatalf("OCC hit id=0: perm=%v exists=%v err=%v", perm, exists, err)
	}
	sawPermRead := false
	for _, r := range rec.CaptureReadSet().Reads {
		if r.Key.Kind == TransactionAccessAccountKV && r.Key.Address == addr && r.Key.KVDomain == kvdomains.AccountPermissionAux {
			sawPermRead = true
		}
	}
	if !sawPermRead {
		t.Fatal("expected OCC AccountPermissionAux read to be recorded on miss-cache hit")
	}

	// Copy must start with a clean miss cache (never aliasing parent).
	cp, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if len(cp.defaultPermissionMissCache) != 0 {
		t.Fatalf("expected Copy() defaultPermissionMissCache empty, got %d", len(cp.defaultPermissionMissCache))
	}

	// Mutating permissions must invalidate the miss cache immediately and stay visible.
	ownerPerm := splitTestPermission(corepb.Permission_Owner, 0, "custom-owner", 0x92)
	val, err := encodeAccountPermission(ownerPerm)
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.AccountPermissionAux, accountOwnerPermissionKey, val); err != nil {
		t.Fatal(err)
	}
	if len(sdb.defaultPermissionMissCache) != 0 {
		t.Fatalf("expected miss cache invalidated after permission write, got %d", len(sdb.defaultPermissionMissCache))
	}
	perm, exists, err = sdb.AccountPermissionOrMissing(addr, 0)
	if err != nil || !exists || perm == nil || perm.PermissionName != "custom-owner" {
		t.Fatalf("post-write id=0: perm=%v exists=%v err=%v", perm, exists, err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	perm, exists, err = sdb.AccountPermissionOrMissing(addr, 0)
	if err != nil || !exists || perm == nil || perm.PermissionName != "custom-owner" {
		t.Fatalf("post-commit-eviction id=0: perm=%v exists=%v err=%v", perm, exists, err)
	}
	// Non-nil committed permission hit must now be cached and survive object eviction.
	cachedEntry, ok := sdb.defaultPermissionMissCache[accountPermissionMissKey{addr: addr, id: 0}]
	if !ok || cachedEntry.perm == nil || cachedEntry.perm.PermissionName != "custom-owner" {
		t.Fatalf("expected non-nil custom permission cached after commit, got ok=%v entry=%+v", ok, cachedEntry)
	}

	// Simulate 2-generation hot->warm rotation: entry moved into prev bank must
	// still hit, promote back into hot bank, and invalidate cleanly on write.
	sdb.defaultPermissionMissCachePrev = sdb.defaultPermissionMissCache
	sdb.defaultPermissionMissCache = make(map[accountPermissionMissKey]accountPermissionCacheEntry, 8)
	for range 6 {
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	perm, exists, err = sdb.AccountPermissionOrMissing(addr, 0)
	if err != nil || !exists || perm == nil || perm.PermissionName != "custom-owner" {
		t.Fatalf("warm-bank hit id=0: perm=%v exists=%v err=%v", perm, exists, err)
	}
	if promoted, ok := sdb.defaultPermissionMissCache[accountPermissionMissKey{addr: addr, id: 0}]; !ok || promoted.perm == nil {
		t.Fatalf("expected warm-bank hit to promote into hot bank")
	}
	// Invalidating must clear BOTH hot and warm banks.
	sdb.invalidateDefaultPermissionMissCache(addr)
	if _, ok := sdb.defaultPermissionMissCache[accountPermissionMissKey{addr: addr, id: 0}]; ok {
		t.Fatal("hot bank not invalidated")
	}
	if _, ok := sdb.defaultPermissionMissCachePrev[accountPermissionMissKey{addr: addr, id: 0}]; ok {
		t.Fatal("warm bank not invalidated")
	}
	cp2, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if len(cp2.defaultPermissionMissCache) != 0 || len(cp2.defaultPermissionMissCachePrev) != 0 {
		t.Fatal("Copy() must reset both permission cache banks")
	}
}

func TestSetShortLivedReadViewSkipsCrossObjectCaches(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(diskdb)
	seed, err := New(tcommon.Hash(ethtypes.EmptyRootHash), db)
	if err != nil {
		t.Fatal(err)
	}
	customAddr := testAddr(0x9a)
	defaultAddr := testAddr(0x9b)
	contractAddr := testAddr(0x9c)

	seed.CreateAccount(customAddr, corepb.AccountType_Normal)
	seed.SetPermissions(customAddr, splitTestPermission(corepb.Permission_Owner, 0, "custom", 0x33), nil, nil)
	seed.CreateAccount(defaultAddr, corepb.AccountType_Normal)
	seed.AddBalance(defaultAddr, 100)
	seed.CreateAccount(contractAddr, corepb.AccountType_Contract)
	seed.SetContract(contractAddr, &contractpb.SmartContract{ContractAddress: contractAddr.Bytes(), Version: 1})

	root, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}

	view, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	view.SetShortLivedReadView()
	if view.supportsExecutionReadCaches() {
		t.Fatal("expected supportsExecutionReadCaches() == false after SetShortLivedReadView()")
	}
	if view.storageReadObserverSlots != nil {
		t.Fatal("expected storageReadObserverSlots nil on fresh StateDB")
	}

	// Custom permission point read populates obj.accountPermissionPoint without
	// allocating defaultPermissionMissCache.
	perm, exists, err := view.AccountPermissionOrMissing(customAddr, 0)
	if err != nil || !exists || perm == nil || perm.GetPermissionName() != "custom" {
		t.Fatalf("custom lookup = perm:%v exists:%v err:%v", perm, exists, err)
	}
	if view.defaultPermissionMissCache != nil || view.defaultPermissionMissCachePrev != nil {
		t.Fatal("short-lived read view must not allocate defaultPermissionMissCache")
	}
	obj := view.stateObjects[customAddr]
	if obj == nil || !obj.accountPermissionPointLoaded || obj.accountPermissionPointID != 0 || obj.accountPermissionPoint == nil {
		t.Fatalf("expected obj.accountPermissionPoint cached, got obj=%+v", obj)
	}

	// Default (absent) permission lookup also caches on obj.accountPermissionPoint
	// without allocating defaultPermissionMissCache.
	defPerm, defExists, err := view.AccountPermissionOrMissing(defaultAddr, 0)
	if err != nil || !defExists || defPerm != nil {
		t.Fatalf("default lookup = perm:%v exists:%v err:%v", defPerm, defExists, err)
	}
	if view.defaultPermissionMissCache != nil || view.defaultPermissionMissCachePrev != nil {
		t.Fatal("short-lived read view must not allocate defaultPermissionMissCache on miss")
	}
	defObj := view.stateObjects[defaultAddr]
	if defObj == nil || !defObj.accountPermissionPointLoaded || defObj.accountPermissionPointID != 0 {
		t.Fatalf("expected default obj.accountPermissionPoint cached, got obj=%+v", defObj)
	}

	// Verify repeated point reads on the same account hit obj.accountPermissionPoint
	// without issuing any further KV reads. Swap only the underlying reader pointer
	// rather than calling setAccountKVLatestView, which intentionally clears
	// durable permission point caches when switching backing views.
	counter := &countingGenerationBatchReader{}
	view.accountKVLatestReader = counter
	view.accountKVLatestIterator = nil
	perm2, exists2, err := view.AccountPermissionOrMissing(customAddr, 0)
	if err != nil || !exists2 || perm2 == nil || perm2.GetPermissionName() != "custom" {
		t.Fatalf("cached custom lookup = perm:%v exists:%v err:%v", perm2, exists2, err)
	}
	defPerm2, defExists2, err := view.AccountPermissionOrMissing(defaultAddr, 0)
	if err != nil || !defExists2 || defPerm2 != nil {
		t.Fatalf("cached default lookup = perm:%v exists:%v err:%v", defPerm2, defExists2, err)
	}
	if counter.pointReads != 0 {
		t.Fatalf("expected repeated lookups to hit obj.accountPermissionPoint, got %d KV reads", counter.pointReads)
	}

	// ContractRuntime also skips contractRuntimeCache allocation.
	view2, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	view2.SetShortLivedReadView()
	if rt, ok := view2.ContractRuntime(contractAddr); !ok || rt.Version != 1 {
		t.Fatalf("ContractRuntime = (%+v, %v), want version=1", rt, ok)
	}
	if view2.contractRuntimeCache != nil {
		t.Fatal("short-lived read view must not allocate contractRuntimeCache")
	}

	// Copy preserves shortLivedReadView so cloned views also skip cross-object caches.
	cp, err := view2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if !cp.shortLivedReadView || cp.supportsExecutionReadCaches() {
		t.Fatal("Copy() must preserve shortLivedReadView")
	}
	if _, _, err := cp.AccountPermissionOrMissing(customAddr, 0); err != nil {
		t.Fatal(err)
	}
	if cp.defaultPermissionMissCache != nil {
		t.Fatal("copied short-lived view allocated defaultPermissionMissCache")
	}

	// Lazy storageReadObserverSlots allocates only when BeginStorageReadObservation is called.
	slot := tcommon.Hash{31: 0x09}
	view2.BeginStorageReadObservation(contractAddr)
	if view2.storageReadObserverSlots == nil {
		t.Fatal("expected BeginStorageReadObservation to allocate storageReadObserverSlots")
	}
	_ = view2.GetState(contractAddr, slot)
	observed := view2.FinishStorageReadObservation()
	if len(observed) != 1 || observed[0] != slot {
		t.Fatalf("observed slots = %x, want [%x]", observed, slot)
	}
	cpObs, err := view2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if cpObs.storageReadObserverSlots != nil {
		t.Fatal("Copy() must reset storageReadObserverSlots to nil")
	}
}

func TestCleanAccountDemotionPreservesDefaultPermissionMissOnly(t *testing.T) {
	db := NewDatabase(ethrawdb.NewMemoryDatabase())
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	defaultAddr := testAddr(0xe1)
	customAddr := testAddr(0xe2)
	sdb.CreateAccount(defaultAddr, corepb.AccountType_Normal)
	sdb.CreateAccount(customAddr, corepb.AccountType_Normal)
	customPerm := &corepb.Permission{
		Type:           corepb.Permission_Owner,
		Id:             0,
		PermissionName: "custom-owner",
		Threshold:      1,
		Keys:           []*corepb.Key{{Address: customAddr.Bytes(), Weight: 1}},
	}
	if err := sdb.writeAccountPermissions(sdb.stateObjects[customAddr], customPerm, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Populate point caches on both clean objects.
	permDef, exists, err := sdb.AccountPermissionOrMissing(defaultAddr, 0)
	if err != nil || !exists || permDef != nil {
		t.Fatalf("default AccountPermissionOrMissing = (%v, %v, %v)", permDef, exists, err)
	}
	permCust, exists, err := sdb.AccountPermissionOrMissing(customAddr, 0)
	if err != nil || !exists || permCust == nil {
		t.Fatalf("custom AccountPermissionOrMissing = (%v, %v, %v)", permCust, exists, err)
	}

	// Rotate four times to demote both objects to cleanAccountCache.
	for i := 0; i < 5; i++ {
		sdb.rotateStateObjectWorkingSet()
	}
	defCached := sdb.cleanAccountCache[defaultAddr]
	if defCached == nil {
		t.Fatal("expected defaultAddr in cleanAccountCache")
	}
	if !defCached.accountPermissionPointLoaded || defCached.accountPermissionPointID != 0 || defCached.accountPermissionPoint != nil {
		t.Fatalf("default permission miss not preserved across demotion: loaded=%v id=%d perm=%v",
			defCached.accountPermissionPointLoaded, defCached.accountPermissionPointID, defCached.accountPermissionPoint)
	}
	custCached := sdb.cleanAccountCache[customAddr]
	if custCached == nil {
		t.Fatal("expected customAddr in cleanAccountCache")
	}
	if custCached.accountPermissionPointLoaded || custCached.accountPermissionPoint != nil {
		t.Fatalf("custom permission pointer must be cleared on demotion: loaded=%v perm=%v",
			custCached.accountPermissionPointLoaded, custCached.accountPermissionPoint)
	}

	// Promote defaultAddr, then update its permission and verify invalidation.
	if perm, exists, err := sdb.AccountPermissionOrMissing(defaultAddr, 0); err != nil || !exists || perm != nil {
		t.Fatalf("re-promoted default AccountPermissionOrMissing = (%v, %v, %v)", perm, exists, err)
	}
	newOwner := &corepb.Permission{
		Type:           corepb.Permission_Owner,
		Id:             0,
		PermissionName: "updated-owner",
		Threshold:      1,
		Keys:           []*corepb.Key{{Address: defaultAddr.Bytes(), Weight: 1}},
	}
	if err := sdb.writeAccountPermissions(sdb.stateObjects[defaultAddr], newOwner, nil, nil); err != nil {
		t.Fatal(err)
	}
	gotPerm, exists, err := sdb.AccountPermissionOrMissing(defaultAddr, 0)
	if err != nil || !exists || gotPerm == nil || gotPerm.GetPermissionName() != "updated-owner" {
		t.Fatalf("post-update AccountPermissionOrMissing = (%v, %v, %v)", gotPerm, exists, err)
	}
}

type staticVersionedKVReader struct {
	key    TransactionAccessKey
	value  TransactionWriteValue
	writer int
}

func (r *staticVersionedKVReader) ReadTransactionVersionedValue(key TransactionAccessKey, txIndex int) (TransactionWriteValue, int, bool) {
	if key == r.key && r.writer < txIndex {
		return r.value, r.writer, true
	}
	return TransactionWriteValue{}, 0, false
}

func TestPromotedDefaultPermissionMissInvalidatedByVersionedReader(t *testing.T) {
	db := NewDatabase(ethrawdb.NewMemoryDatabase())
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0xe3)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	// Populate negative point cache on clean object, demote, then promote via GetBalance.
	if perm, exists, err := sdb.AccountPermissionOrMissing(addr, 0); err != nil || !exists || perm != nil {
		t.Fatalf("initial AccountPermissionOrMissing = (%v, %v, %v)", perm, exists, err)
	}
	for i := 0; i < 5; i++ {
		sdb.rotateStateObjectWorkingSet()
	}
	_ = sdb.GetBalance(addr)

	versionedOwner := &corepb.Permission{
		Type:           corepb.Permission_Owner,
		Id:             0,
		PermissionName: "versioned-owner",
		Threshold:      1,
		Keys:           []*corepb.Key{{Address: addr.Bytes(), Weight: 1}},
	}
	encodedOwner, err := appendAccountPermission(nil, versionedOwner)
	if err != nil {
		t.Fatal(err)
	}
	vReader := &staticVersionedKVReader{
		key: TransactionAccessKey{
			Kind:       TransactionAccessAccountKV,
			Address:    addr,
			KVDomain:   kvdomains.AccountPermissionAux,
			LogicalKey: string(accountOwnerPermissionKey),
		},
		value:  TransactionWriteValue{Exists: true, Value: encodedOwner},
		writer: 1,
	}

	for _, tc := range []struct {
		name        string
		prepare     func(*StateDB)
		copy        func(*StateDB) (*StateDB, error)
		expectPoint bool
	}{
		{
			name:        "Copy",
			copy:        func(s *StateDB) (*StateDB, error) { return s.Copy() },
			expectPoint: true,
		},
		{
			name: "CopyBlockExecutionBaseDirtyBalance",
			prepare: func(s *StateDB) {
				// Make the promoted account dirty via an unrelated balance change so
				// CopyBlockExecutionBase retains the object and its negative point cache.
				s.AddBalance(addr, 1)
			},
			copy:        func(s *StateDB) (*StateDB, error) { return s.CopyBlockExecutionBase() },
			expectPoint: true,
		},
		{
			name: "CopyFullMaterializedPermissions",
			prepare: func(s *StateDB) {
				// Fully materialize permissions via GetAccount before copying.
				_ = s.GetAccount(addr)
			},
			copy: func(s *StateDB) (*StateDB, error) { return s.Copy() },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, err := sdb.Copy()
			if err != nil {
				t.Fatal(err)
			}
			if tc.prepare != nil {
				tc.prepare(base)
			}
			cp, err := tc.copy(base)
			if err != nil {
				t.Fatal(err)
			}
			if tc.expectPoint {
				obj := cp.stateObjects[addr]
				if obj == nil || !obj.accountPermissionPointLoaded || obj.accountPermissionPoint != nil {
					t.Fatalf("%s did not retain negative permission point before versioned bind: obj=%v", tc.name, obj)
				}
			}
			cp.SetTransactionVersionedValueReader(vReader, 2)
			perm, exists, err := cp.AccountPermissionOrMissing(addr, 0)
			if err != nil || !exists || perm == nil || perm.GetPermissionName() != "versioned-owner" {
				t.Fatalf("%s AccountPermissionOrMissing = (%v, %v, %v), want versioned-owner", tc.name, perm, exists, err)
			}
		})
	}

	// Switching the underlying physical KV store via SetAccountKVIndexStore must
	// also invalidate retained permission caches on active promoted objects.
	otherKV := ethrawdb.NewMemoryDatabase()
	otherDB := NewDatabase(otherKV)
	otherSDB, err := New(tcommon.Hash{}, otherDB)
	if err != nil {
		t.Fatal(err)
	}
	otherSDB.CreateAccount(addr, corepb.AccountType_Normal)
	if err := otherSDB.writeAccountPermissions(otherSDB.stateObjects[addr], versionedOwner, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := otherSDB.Commit(); err != nil {
		t.Fatal(err)
	}
	rebound, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if obj := rebound.stateObjects[addr]; obj == nil || !obj.accountPermissionPointLoaded {
		t.Fatalf("expected promoted negative point cache before SetAccountKVIndexStore")
	}
	rebound.SetAccountKVIndexStore(otherKV)
	perm, exists, err := rebound.AccountPermissionOrMissing(addr, 0)
	if err != nil || !exists || perm == nil || perm.GetPermissionName() != "versioned-owner" {
		t.Fatalf("post-SetAccountKVIndexStore AccountPermissionOrMissing = (%v, %v, %v), want versioned-owner", perm, exists, err)
	}
}
