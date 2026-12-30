package state

import (
	"bytes"
	"errors"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestTVMStorageMigrationModes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		protect bool
	}{
		{"proposal 99", false},
		{"proposal 102 only", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStateDB(t)
			addr := testAddr(1)
			key := tcommon.Hash{31: 7}
			value := tcommon.Hash{31: 42}
			var empty tcommon.Hash
			legacy := LegacyStorageRowKey(addr, key, nil)
			newKey := OptimizedStorageRowKey(addr, key, nil)
			if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legacy[:], value[:]); err != nil {
				t.Fatal(err)
			}

			snap := s.Snapshot()
			storage := &TVMStorage{Optimize: true, ProtectLegacyReads: tc.protect}
			got, exists, alias, err := storage.Read(s, addr, key)
			if err != nil || alias || !exists || got != value {
				t.Fatalf("initial read: value=%x, exists=%v, alias=%v, err=%v", got, exists, alias, err)
			}
			if _, found, err := s.GetAccountKV(addr, kvdomains.ContractStorage, legacy[:]); err != nil || found != tc.protect {
				t.Fatalf("legacy presence after read = %v, err=%v", found, err)
			}
			if err := storage.Write(s, addr, key, tcommon.Hash{}); err != nil {
				t.Fatal(err)
			}
			if raw, found, err := s.GetAccountKV(addr, kvdomains.ContractStorage, newKey); err != nil || !found || !bytes.Equal(raw, empty[:]) {
				t.Fatalf("optimized zero row: value=%x, found=%v, err=%v", raw, found, err)
			}
			if _, found, err := s.GetAccountKV(addr, kvdomains.ContractStorage, legacy[:]); err != nil || found {
				t.Fatalf("legacy presence after write = %v, err=%v", found, err)
			}
			next := &TVMStorage{Optimize: true, ProtectLegacyReads: tc.protect}
			zero, exists, alias, err := next.Read(s, addr, key)
			if err != nil || alias || exists || zero != (tcommon.Hash{}) {
				t.Fatalf("next transaction zero read: value=%x, exists=%v, alias=%v, err=%v", zero, exists, alias, err)
			}

			s.RevertToSnapshot(snap)
			if _, found, err := s.GetAccountKV(addr, kvdomains.ContractStorage, newKey); err != nil || found {
				t.Fatalf("optimized presence after rollback = %v, err=%v", found, err)
			}
			restored, exists, alias, err := storage.Read(s, addr, key)
			if err != nil || alias || !exists || restored != value {
				t.Fatalf("rollback read: value=%x, exists=%v, alias=%v, err=%v", restored, exists, alias, err)
			}
			if err := storage.Write(s, addr, key, tcommon.Hash{}); err != nil {
				t.Fatal(err)
			}
			root, err := s.Commit()
			if err != nil {
				t.Fatal(err)
			}
			reopened, err := New(root, s.db)
			if err != nil {
				t.Fatal(err)
			}
			if value, err := reopened.GetStateStrict(addr, key); err != nil || value != (tcommon.Hash{}) {
				t.Fatalf("persisted zero row: value=%x, err=%v", value, err)
			}
			if _, found, err := reopened.GetAccountKV(addr, kvdomains.ContractStorage, legacy[:]); err != nil || found {
				t.Fatalf("persisted legacy row after migration: found=%v, err=%v", found, err)
			}
		})
	}
}

func TestLegacyStoragePhysicalOverlayWinsOverCleanLogicalCache(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(1)
	slot := tcommon.Hash{31: 5}
	initial, next := tcommon.Hash{31: 7}, tcommon.Hash{31: 8}
	s.SetState(addr, slot, initial)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s, err = New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.GetState(addr, slot); got != initial {
		t.Fatalf("prewarm storage = %x, want %x", got, initial)
	}
	row := s.LegacyTVMStorageRowKey(addr, slot)
	snap := s.Snapshot()
	if err := s.WriteLegacyTVMStorageRow(addr, row, next, nil); err != nil {
		t.Fatal(err)
	}
	s.FinalizeTransaction()
	if got, exists := s.GetStateWithExist(addr, slot); got != next || !exists {
		t.Fatalf("logical read after publication = %x, exists=%v", got, exists)
	}
	if got, err := s.GetStateStrict(addr, slot); err != nil || got != next {
		t.Fatalf("strict read after publication = %x, err=%v", got, err)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, row, tcommon.Hash{}, nil); err != nil {
		t.Fatal(err)
	}
	if got, exists := s.GetStateWithExist(addr, slot); got != (tcommon.Hash{}) || exists {
		t.Fatalf("logical read after delete = %x, exists=%v", got, exists)
	}
	s.RevertToSnapshot(snap)
	if got := s.GetState(addr, slot); got != initial {
		t.Fatalf("logical cache after rollback = %x, want %x", got, initial)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, row, next, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := s.GetState(addr, slot); got != next {
		t.Fatalf("logical cache after block commit = %x, want %x", got, next)
	}
}

func TestReadLegacyTVMStorageRowBeforeImages(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(0x55)
	slot32 := tcommon.Hash{31: 1}
	slotShort := tcommon.Hash{31: 2}
	val32 := tcommon.Hash{31: 99}
	shortBytes := []byte{0x07, 0x08}

	key32 := s.LegacyTVMStorageRowKey(addr, slot32)
	keyShort := s.LegacyTVMStorageRowKey(addr, slotShort)
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key32[:], val32[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, keyShort[:], shortBytes); err != nil {
		t.Fatal(err)
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	got32, beforeNon32, hasBefore, before32, exists, err := reopened.ReadLegacyTVMStorageRow(addr, slot32, key32)
	if err != nil || !exists || !hasBefore || !before32 || beforeNon32 != nil || got32 != val32 {
		t.Fatalf("32-byte row = (%x, %x, hasBefore=%v, before32=%v, exists=%v, err=%v)", got32, beforeNon32, hasBefore, before32, exists, err)
	}
	gotShort, beforeShort, hasShort, isShort32, existsShort, err := reopened.ReadLegacyTVMStorageRow(addr, slotShort, keyShort)
	if err != nil || !existsShort || !hasShort || isShort32 || !bytes.Equal(beforeShort, shortBytes) || gotShort != (tcommon.Hash{30: 0x07, 31: 0x08}) {
		t.Fatalf("short row = (%x, %x, hasBefore=%v, before32=%v, exists=%v, err=%v)", gotShort, beforeShort, hasShort, isShort32, existsShort, err)
	}

	// Verify 32-byte SLOAD commits properly with reconstructed value[:].
	next := tcommon.Hash{31: 123}
	if err := reopened.WriteLegacyTVMStorageRow(addr, key32, next, got32[:]); err != nil {
		t.Fatal(err)
	}
	if got := reopened.GetState(addr, slot32); got != next {
		t.Fatalf("updated state = %x, want %x", got, next)
	}
}

var (
	benchLegacyStorageHashSink tcommon.Hash
	benchLegacyStorageBoolSink bool
)

func BenchmarkReadLegacyTVMStorageRow(b *testing.B) {
	s := newTestStateDB(b)
	addr := testAddr(0x56)
	slot := tcommon.Hash{31: 11}
	val := tcommon.Hash{0: 1, 31: 9}
	key := s.LegacyTVMStorageRowKey(addr, slot)
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key[:], val[:]); err != nil {
		b.Fatal(err)
	}
	root, err := s.Commit()
	if err != nil {
		b.Fatal(err)
	}
	reopened, err := New(root, s.db)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		v, _, hasBefore, _, exists, err := reopened.ReadLegacyTVMStorageRow(addr, slot, key)
		if err != nil || !exists || !hasBefore {
			b.Fatalf("read failed: exists=%v hasBefore=%v err=%v", exists, hasBefore, err)
		}
		benchLegacyStorageHashSink = v
		benchLegacyStorageBoolSink = exists
	}
}

func BenchmarkWriteLegacyTVMStorageRow(b *testing.B) {
	s := newTestStateDB(b)
	addr := testAddr(0x57)
	slot := tcommon.Hash{31: 12}
	key := s.LegacyTVMStorageRowKey(addr, slot)
	prev := tcommon.Hash{0: 1, 31: 9}
	next := tcommon.Hash{0: 2, 31: 10}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key[:], prev[:]); err != nil {
		b.Fatal(err)
	}
	root, err := s.Commit()
	if err != nil {
		b.Fatal(err)
	}
	reopened, err := New(root, s.db)
	if err != nil {
		b.Fatal(err)
	}
	before := prev[:]
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		val := next
		if i&1 == 1 {
			val = prev
		}
		if err := reopened.WriteLegacyTVMStorageRow(addr, key, val, before); err != nil {
			b.Fatal(err)
		}
		if i&255 == 255 {
			reopened.resetJournal()
			reopened.kvEntryArena.reset()
		}
	}
}

func TestLegacyStorageRowCacheDifferentialParity(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(0x61)
	slotA := tcommon.Hash{31: 1}
	slotB := tcommon.Hash{31: 2}
	slotC := tcommon.Hash{31: 3}
	slotAbsent := tcommon.Hash{31: 4}
	slotShort := tcommon.Hash{31: 5}
	slotZero := tcommon.Hash{31: 6}

	keyA := s.LegacyTVMStorageRowKey(addr, slotA)
	keyB := s.LegacyTVMStorageRowKey(addr, slotB)
	keyC := s.LegacyTVMStorageRowKey(addr, slotC)
	keyAbsent := s.LegacyTVMStorageRowKey(addr, slotAbsent)
	keyShort := s.LegacyTVMStorageRowKey(addr, slotShort)
	keyZero := s.LegacyTVMStorageRowKey(addr, slotZero)

	valA1 := tcommon.Hash{31: 0x11}
	valA2 := tcommon.Hash{31: 0x22}
	valB1 := tcommon.Hash{31: 0x33}
	valC1 := tcommon.Hash{0: 0xaa, 31: 0x44}
	shortRaw := []byte{0x05, 0x06, 0x07}
	zeroRaw := make([]byte, tcommon.HashLength)

	assertRowMatchesOracle := func(step string, cached *StateDB, root tcommon.Hash, slot, key tcommon.Hash) {
		t.Helper()
		oracle, err := New(root, cached.db)
		if err != nil {
			t.Fatalf("%s: open oracle: %v", step, err)
		}
		v1, b1, hb1, b32_1, ex1, err1 := cached.ReadLegacyTVMStorageRow(addr, slot, key)
		v2, b2, hb2, b32_2, ex2, err2 := oracle.ReadLegacyTVMStorageRow(addr, slot, key)
		if (err1 != nil) != (err2 != nil) || v1 != v2 || !bytes.Equal(b1, b2) || hb1 != hb2 || b32_1 != b32_2 || ex1 != ex2 {
			t.Fatalf("%s: cached=(%x,%x,hb=%v,b32=%v,ex=%v,err=%v) != oracle=(%x,%x,hb=%v,b32=%v,ex=%v,err=%v)",
				step, v1, b1, hb1, b32_1, ex1, err1, v2, b2, hb2, b32_2, ex2, err2)
		}
	}

	// Block 1: seed 32-byte, short, and present-zero rows.
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, keyA[:], valA1[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, keyShort[:], shortRaw); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, keyZero[:], zeroRaw); err != nil {
		t.Fatal(err)
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Warm clean cache (hits + absent miss + short + present-zero) and compare vs fresh oracle.
	for _, pair := range [][2]tcommon.Hash{
		{slotA, keyA}, {slotB, keyB}, {slotAbsent, keyAbsent}, {slotShort, keyShort}, {slotZero, keyZero},
	} {
		assertRowMatchesOracle("block1-warm-1", s, root, pair[0], pair[1])
		assertRowMatchesOracle("block1-warm-2", s, root, pair[0], pair[1])
	}

	// Block 2: write + delete + revert must NOT pollute clean pre-block cache.
	snap := s.Snapshot()
	if err := s.WriteLegacyTVMStorageRow(addr, keyA, valA2, valA1[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, keyB, valB1, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, keyShort, tcommon.Hash{}, shortRaw); err != nil {
		t.Fatal(err)
	}
	if v, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, slotA, keyA); err != nil || !ex || v != valA2 {
		t.Fatalf("dirty read keyA = (%x, ex=%v, err=%v)", v, ex, err)
	}
	if _, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, slotShort, keyShort); err != nil || ex {
		t.Fatalf("dirty deleted read keyShort = (ex=%v, err=%v)", ex, err)
	}
	s.RevertToSnapshot(snap)
	for _, pair := range [][2]tcommon.Hash{
		{slotA, keyA}, {slotB, keyB}, {slotShort, keyShort}, {slotZero, keyZero},
	} {
		assertRowMatchesOracle("after-revert", s, root, pair[0], pair[1])
	}

	// Commit Block 2: overwrite keyA, insert keyB (from cached absent), delete keyShort, delete absent keyAbsent (no-op), SetState slotC.
	if err := s.WriteLegacyTVMStorageRow(addr, keyA, valA2, valA1[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, keyB, valB1, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, keyShort, tcommon.Hash{}, shortRaw); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, keyAbsent, tcommon.Hash{}, nil); err != nil {
		t.Fatal(err)
	}
	s.SetState(addr, slotC, valC1)
	root, err = s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	// Non-vacuity guard: standalone Commit must retain updated legacyStorageRows
	// so the cross-commit assertions below genuinely exercise cached entries.
	if obj := s.stateObjects[addr]; obj == nil || len(obj.legacyStorageRows) < 5 {
		t.Fatalf("expected surviving updated legacyStorageRows after standalone Commit, got obj=%v len=%d", obj != nil, len(obj.legacyStorageRows))
	}
	if cachedA, ok := s.stateObjects[addr].legacyStorageRows[keyA]; !ok || !cachedA.exists || cachedA.value != valA2 {
		t.Fatalf("expected cached keyA=%x after commit, got ok=%v row=%+v", valA2, ok, cachedA)
	}
	if cachedShort, ok := s.stateObjects[addr].legacyStorageRows[keyShort]; !ok || cachedShort.exists {
		t.Fatalf("expected cached deleted keyShort after commit, got ok=%v row=%+v", ok, cachedShort)
	}
	for _, pair := range [][2]tcommon.Hash{
		{slotA, keyA}, {slotB, keyB}, {slotC, keyC}, {slotAbsent, keyAbsent}, {slotShort, keyShort}, {slotZero, keyZero},
	} {
		assertRowMatchesOracle("block2-committed", s, root, pair[0], pair[1])
	}

	// Copy isolation: mutations on copy must not disturb parent clean cache.
	cp, err := s.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if err := cp.WriteLegacyTVMStorageRow(addr, keyA, tcommon.Hash{}, nil); err != nil {
		t.Fatal(err)
	}
	assertRowMatchesOracle("after-copy-mutate", s, root, slotA, keyA)

	// ResetAccountKV + revert must restore prior generation cleanly.
	snapReset := s.Snapshot()
	if err := s.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, slotA, keyA); err != nil || ex {
		t.Fatalf("after ResetAccountKV read keyA = (ex=%v, err=%v), want absent", ex, err)
	}
	s.RevertToSnapshot(snapReset)
	assertRowMatchesOracle("after-reset-revert", s, root, slotA, keyA)

	// ResetAccountKV + commit must never serve old-generation cached rows.
	if err := s.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	root, err = s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if obj := s.stateObjects[addr]; obj != nil && len(obj.legacyStorageRows) != 0 {
		t.Fatalf("ResetAccountKV commit must clear legacyStorageRows, got len=%d", len(obj.legacyStorageRows))
	}
	for _, pair := range [][2]tcommon.Hash{
		{slotA, keyA}, {slotB, keyB}, {slotC, keyC}, {slotZero, keyZero},
	} {
		assertRowMatchesOracle("after-reset-commit", s, root, pair[0], pair[1])
	}

	// SelfDestruct + commit + recreate must never leak old storage.
	if err := s.WriteLegacyTVMStorageRow(addr, keyA, valA1, nil); err != nil {
		t.Fatal(err)
	}
	root, err = s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	assertRowMatchesOracle("before-selfdestruct", s, root, slotA, keyA)
	if obj := s.stateObjects[addr]; obj == nil || len(obj.legacyStorageRows) == 0 {
		t.Fatal("expected populated legacyStorageRows before SelfDestruct")
	}
	s.SelfDestruct(addr)
	s.FinalizeTransaction()
	root, err = s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if obj := s.stateObjects[addr]; obj != nil && len(obj.legacyStorageRows) != 0 {
		t.Fatalf("SelfDestruct commit must clear legacyStorageRows, got len=%d", len(obj.legacyStorageRows))
	}
	s.CreateAccount(addr, 2)
	root, err = s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	assertRowMatchesOracle("after-selfdestruct-recreate", s, root, slotA, keyA)

	// Oversized legacyStorageRows cache (> maxStateObjectCachedStorageSlots) is bounded at commit rotation.
	obj := s.getStateObject(addr)
	for i := 0; i <= maxStateObjectCachedStorageSlots; i++ {
		var k tcommon.Hash
		k[30] = byte(i >> 8)
		k[31] = byte(i)
		obj.cacheLegacyStorageRow(k, legacyPhysicalRow{value: k, exists: true, before32: true})
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	if obj := s.stateObjects[addr]; obj != nil && len(obj.legacyStorageRows) != 0 {
		t.Fatalf("oversized legacyStorageRows not released: len=%d", len(obj.legacyStorageRows))
	}
}

func TestLegacyStorageRowCacheBlockBufferCommitScopeParity(t *testing.T) {
	base := ethrawdb.NewMemoryDatabase()
	buf := blockbuffer.New(base)
	db := NewDatabase(base)
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.SetAccountKVIndexStore(buf)
	scope := s.NewCommitScope()
	defer scope.Discard()

	addr := testAddr(0x73)
	slot1 := tcommon.Hash{31: 1}
	slot2 := tcommon.Hash{31: 2}
	key1 := s.LegacyTVMStorageRowKey(addr, slot1)
	key2 := s.LegacyTVMStorageRowKey(addr, slot2)
	val1 := tcommon.Hash{31: 0xaa}
	val2 := tcommon.Hash{31: 0xbb}
	val3 := tcommon.Hash{31: 0xcc}

	// Block 1 inside long-lived CommitScope.
	buf.BeginBlock(tcommon.Hash{31: 1}, 1)
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key1[:], val1[:]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 1}); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	// Warm clean cache inside CommitScope and verify survival across Block 2 commit.
	v, _, hb, b32, ex, err := s.ReadLegacyTVMStorageRow(addr, slot1, key1)
	if err != nil || !ex || !hb || !b32 || v != val1 {
		t.Fatalf("block1 read key1 = (%x, hb=%v, b32=%v, ex=%v, err=%v)", v, hb, b32, ex, err)
	}
	if _, _, _, _, ex2, err := s.ReadLegacyTVMStorageRow(addr, slot2, key2); err != nil || ex2 {
		t.Fatalf("block1 read key2 = (ex=%v, err=%v)", ex2, err)
	}

	buf.BeginBlock(tcommon.Hash{31: 2}, 2)
	if err := s.WriteLegacyTVMStorageRow(addr, key1, val2, val1[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteLegacyTVMStorageRow(addr, key2, val3, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 2}); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	obj := s.stateObjects[addr]
	if obj == nil || len(obj.legacyStorageRows) != 2 {
		t.Fatalf("expected 2 cached legacyStorageRows in CommitScope after block 2, got %d", len(obj.legacyStorageRows))
	}
	if obj.legacyStorageRows[key1].value != val2 || obj.legacyStorageRows[key2].value != val3 {
		t.Fatalf("unexpected cached values after block 2: key1=%x key2=%x", obj.legacyStorageRows[key1].value, obj.legacyStorageRows[key2].value)
	}

	// Discard must wipe legacyStorageRows to prevent stale reads after aborting a scope.
	scope.Discard()
	if len(obj.legacyStorageRows) != 0 {
		t.Fatalf("CommitScope.Discard must clear legacyStorageRows, got len=%d", len(obj.legacyStorageRows))
	}
}

func TestWriteLegacyTVMStorageRowOCCReadSetAndOverrideParity(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(0x88)
	slotA := tcommon.Hash{31: 1}
	slotB := tcommon.Hash{31: 2}
	keyA := s.LegacyTVMStorageRowKey(addr, slotA)
	keyB := s.LegacyTVMStorageRowKey(addr, slotB)
	valA := tcommon.Hash{31: 0x11}
	valB := tcommon.Hash{31: 0x22}

	s.CreateAccount(addr, 2)
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, keyA[:], valA[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}

	// Warm absent cache for keyB and present cache for keyA.
	if _, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, slotB, keyB); err != nil || ex {
		t.Fatalf("warm absent keyB = (ex=%v, err=%v)", ex, err)
	}
	if v, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, slotA, keyA); err != nil || !ex || v != valA {
		t.Fatalf("warm present keyA = (%x, ex=%v, err=%v)", v, ex, err)
	}

	// Verify write and delete paths succeed cleanly over warmed caches.
	for name, fn := range map[string]func() error{
		"write-absent-before-nil":   func() error { return s.WriteLegacyTVMStorageRow(addr, keyB, valB, nil) },
		"write-present-with-before": func() error { return s.WriteLegacyTVMStorageRow(addr, keyA, valB, valA[:]) },
		"delete-present-before-nil": func() error { return s.WriteLegacyTVMStorageRow(addr, keyA, tcommon.Hash{}, nil) },
		"delete-absent-before-nil":  func() error { return s.WriteLegacyTVMStorageRow(addr, keyB, tcommon.Hash{}, nil) },
	} {
		snap := s.Snapshot()
		err := fn()
		s.RevertToSnapshot(snap)
		if err != nil {
			t.Fatalf("%s: unexpected err: %v", name, err)
		}
	}

	// ReplaceContractStorageForOverride clears durable keyA logically to 0;
	// writing back the original durable value valA via WriteLegacyTVMStorageRow
	// with before == nil must NOT be dropped as a no-op.
	cp, err := s.Copy()
	if err != nil {
		t.Fatal(err)
	}
	cp.ReplaceContractStorageForOverride(addr, map[tcommon.Hash]tcommon.Hash{}, false)
	if _, _, _, _, ex, err := cp.ReadLegacyTVMStorageRow(addr, slotA, keyA); err != nil || ex {
		t.Fatalf("after override read keyA = (ex=%v, err=%v), want absent", ex, err)
	}
	if err := cp.WriteLegacyTVMStorageRow(addr, keyA, valA, nil); err != nil {
		t.Fatal(err)
	}
	if v, _, _, _, ex, err := cp.ReadLegacyTVMStorageRow(addr, slotA, keyA); err != nil || !ex || v != valA {
		t.Fatalf("after override writeback read keyA = (%x, ex=%v, err=%v), want %x", v, ex, err, valA)
	}
}

func TestLegacyStorageRowCacheSecondChanceEvictionAndFreshness(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(0x89)
	s.CreateAccount(addr, 2)

	// Seed a hot slot and a cold slot.
	hotSlot := tcommon.Hash{31: 1}
	coldSlot := tcommon.Hash{31: 2}
	hotKey := s.LegacyTVMStorageRowKey(addr, hotSlot)
	coldKey := s.LegacyTVMStorageRowKey(addr, coldSlot)
	hotVal1 := tcommon.Hash{31: 0x11}
	hotVal2 := tcommon.Hash{31: 0x22}
	coldVal := tcommon.Hash{31: 0x33}

	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, hotKey[:], hotVal1[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, coldKey[:], coldVal[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}

	// Read hotSlot twice (second read promotes hot=true) and coldSlot once (hot=false).
	if v, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, hotSlot, hotKey); err != nil || !ex || v != hotVal1 {
		t.Fatalf("read1 hot = (%x, ex=%v, err=%v)", v, ex, err)
	}
	if v, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, hotSlot, hotKey); err != nil || !ex || v != hotVal1 {
		t.Fatalf("read2 hot = (%x, ex=%v, err=%v)", v, ex, err)
	}
	if v, _, _, _, ex, err := s.ReadLegacyTVMStorageRow(addr, coldSlot, coldKey); err != nil || !ex || v != coldVal {
		t.Fatalf("read1 cold = (%x, ex=%v, err=%v)", v, ex, err)
	}

	// Overflow cache with > maxStateObjectCachedStorageSlots single-hit cold slots
	// AND mutate hotKey in the SAME commit (guaranteeing surviving hot entries
	// are updated before trimming and never left stale).
	obj := s.stateObjects[addr]
	for i := 0; i < maxStateObjectCachedStorageSlots+10; i++ {
		var k tcommon.Hash
		k[0] = 0xee
		k[30] = byte(i >> 8)
		k[31] = byte(i)
		obj.cacheLegacyStorageRow(k, legacyPhysicalRow{value: k, exists: true, before32: true})
	}
	if err := s.WriteLegacyTVMStorageRow(addr, hotKey, hotVal2, hotVal1[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}

	obj = s.stateObjects[addr]
	if obj == nil {
		t.Fatal("expected retained stateObject after commit")
	}
	if len(obj.legacyStorageRows) > maxStateObjectCachedStorageSlots {
		t.Fatalf("legacyStorageRows exceeded cap: len=%d", len(obj.legacyStorageRows))
	}
	row, survived := obj.legacyStorageRows[hotKey]
	if !survived {
		t.Fatal("expected hot slot to survive second-chance trim")
	}
	if row.value != hotVal2 || !row.exists {
		t.Fatalf("surviving hot slot stale: got %x (exists=%v), want %x", row.value, row.exists, hotVal2)
	}
	if _, coldKept := obj.legacyStorageRows[coldKey]; coldKept {
		t.Fatal("expected single-hit cold slot to be evicted during second-chance trim")
	}

	// Pathological all-hot overflow must still bound survivors to <= cap/2.
	for i := 0; i < maxStateObjectCachedStorageSlots+20; i++ {
		var k tcommon.Hash
		k[0] = 0xdd
		k[30] = byte(i >> 8)
		k[31] = byte(i)
		obj.cacheLegacyStorageRow(k, legacyPhysicalRow{value: k, exists: true, before32: true, hot: true})
	}
	obj.trimLegacyStorageRows(maxStateObjectCachedStorageSlots)
	if len(obj.legacyStorageRows) > maxStateObjectCachedStorageSlots/2 {
		t.Fatalf("all-hot trim failed to bound survivors: len=%d > %d", len(obj.legacyStorageRows), maxStateObjectCachedStorageSlots/2)
	}

	// Huge single-block spike (> 2*cap) followed by trim must compact the map
	// backing table so persistently hot contracts (e.g. USDT on 50M-80M) never
	// pin oversized Go map buckets across blocks.
	spikeCount := maxStateObjectCachedStorageSlots*2 + 64
	for i := 0; i < spikeCount; i++ {
		var k tcommon.Hash
		k[0] = 0xcc
		k[29] = byte(i >> 16)
		k[30] = byte(i >> 8)
		k[31] = byte(i)
		obj.cacheLegacyStorageRow(k, legacyPhysicalRow{value: k, exists: true, before32: true, hot: i < 8})
	}
	if obj.legacyStorageRowsHighWater <= maxStateObjectCachedStorageSlots*2 {
		t.Fatalf("expected highWater > %d before compaction, got %d", maxStateObjectCachedStorageSlots*2, obj.legacyStorageRowsHighWater)
	}
	obj.trimLegacyStorageRows(maxStateObjectCachedStorageSlots)
	if len(obj.legacyStorageRows) > maxStateObjectCachedStorageSlots/2 {
		t.Fatalf("post-spike len=%d > %d", len(obj.legacyStorageRows), maxStateObjectCachedStorageSlots/2)
	}
	if obj.legacyStorageRowsHighWater != len(obj.legacyStorageRows) {
		t.Fatalf("expected map compaction to reset highWater to len (%d), got %d", len(obj.legacyStorageRows), obj.legacyStorageRowsHighWater)
	}
}

func TestLegacyTVMStorageCommitterStickyErrorNotBypassed(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(0x66)
	s.CreateAccount(addr, 2)
	slot := tcommon.Hash{31: 0x09}
	orig := tcommon.Hash{31: 0x05}
	phys := s.LegacyTVMStorageRowKey(addr, slot)
	if err := s.WriteLegacyTVMStorageRow(addr, phys, orig, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}

	// Simulate sticky StateDB error set mid-execution: BeginLegacyTVMStorageCommit
	// must not probe StateDB, and WriteRow's fastNoOp must NEVER swallow s.Error().
	sentinel := errors.New("injected sticky state error")
	s.setError(sentinel)
	c := s.BeginLegacyTVMStorageCommit(addr, true)
	if c.obj != nil {
		t.Fatalf("BeginLegacyTVMStorageCommit probed StateDB despite sticky error")
	}
	if err := c.WriteRow(phys, orig, orig, true, true, nil); !errors.Is(err, sentinel) {
		t.Fatalf("WriteRow bypassed sticky error on fastNoOp: got %v, want %v", err, sentinel)
	}
}

func TestGetStateWithExistProposal102OptimizedAndZeroShadowing(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db1 := NewDatabase(disk)
	defer func() { _ = db1.Close() }()

	s1, err := New(tcommon.Hash{}, db1)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x88)
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: 1}
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta)

	slotLegacyOnly := tcommon.Hash{31: 0x01}
	slotOptOnly := tcommon.Hash{31: 0x02}
	slotOptShadowZero := tcommon.Hash{31: 0x03}
	slotOptOverridesLegacy := tcommon.Hash{31: 0x04}

	valLegacy := tcommon.Hash{31: 0x11}
	valOpt := tcommon.Hash{31: 0x22}
	valShadowedLegacy := tcommon.Hash{31: 0x33}
	valOldLegacy := tcommon.Hash{31: 0x44}
	valNewOpt := tcommon.Hash{31: 0x55}

	leg1 := LegacyStorageRowKey(addr, slotLegacyOnly, meta)
	opt2 := OptimizedStorageRowKey(addr, slotOptOnly, meta)
	leg3 := LegacyStorageRowKey(addr, slotOptShadowZero, meta)
	opt3 := OptimizedStorageRowKey(addr, slotOptShadowZero, meta)
	leg4 := LegacyStorageRowKey(addr, slotOptOverridesLegacy, meta)
	opt4 := OptimizedStorageRowKey(addr, slotOptOverridesLegacy, meta)

	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, leg1[:], valLegacy[:]); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, opt2, valOpt[:]); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, leg3[:], valShadowedLegacy[:]); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, opt3, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, leg4[:], valOldLegacy[:]); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, opt4, valNewOpt[:]); err != nil {
		t.Fatal(err)
	}

	// Verify dirty kvDirty visibility BEFORE Commit.
	if got, exists := s1.GetStateWithExist(addr, slotLegacyOnly); !exists || got != valLegacy {
		t.Fatalf("dirty legacy-only = (%x, %v), want (%x, true)", got, exists, valLegacy)
	}
	if got, exists := s1.GetStateWithExist(addr, slotOptOnly); !exists || got != valOpt {
		t.Fatalf("dirty opt-only = (%x, %v), want (%x, true)", got, exists, valOpt)
	}
	if got, exists := s1.GetStateWithExist(addr, slotOptShadowZero); exists || got != (tcommon.Hash{}) {
		t.Fatalf("dirty explicit 48B zero shadow = (%x, %v), want (0, false)", got, exists)
	}
	if got, exists := s1.GetStateWithExist(addr, slotOptOverridesLegacy); !exists || got != valNewOpt {
		t.Fatalf("dirty 48B overrides 32B = (%x, %v), want (%x, true)", got, exists, valNewOpt)
	}

	root1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Reopen on a BRAND-NEW Database instance over the same disk to verify cold
	// detection works across fresh process restarts too.
	db2 := NewDatabase(disk)
	defer func() { _ = db2.Close() }()
	s2, err := New(root1, db2)
	if err != nil {
		t.Fatal(err)
	}

	if got, exists := s2.GetStateWithExist(addr, slotLegacyOnly); !exists || got != valLegacy {
		t.Fatalf("reopened legacy-only = (%x, %v), want (%x, true)", got, exists, valLegacy)
	}
	if got, exists := s2.GetStateWithExist(addr, slotOptOnly); !exists || got != valOpt {
		t.Fatalf("reopened opt-only = (%x, %v), want (%x, true)", got, exists, valOpt)
	}
	if got, exists := s2.GetStateWithExist(addr, slotOptShadowZero); exists || got != (tcommon.Hash{}) {
		t.Fatalf("reopened explicit 48B zero shadow = (%x, %v), want (0, false)", got, exists)
	}
	if got, exists := s2.GetStateWithExist(addr, slotOptOverridesLegacy); !exists || got != valNewOpt {
		t.Fatalf("reopened 48B overrides 32B = (%x, %v), want (%x, true)", got, exists, valNewOpt)
	}

	// Ensure read-only GetStateWithExist did NOT mutate state, and a subsequent
	// SetState after GetStateWithExist preserves exact MuHash3072 commitment parity!
	s2.SetState(addr, slotOptShadowZero, valShadowedLegacy)
	s2.SetState(addr, slotOptOverridesLegacy, tcommon.Hash{31: 0x99})
	root2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil || rebuilt != root2 {
		t.Fatalf("MuHash3072 rebuild after GetState+SetState = (%s, %v), want %s", rebuilt.Hex(), err, root2.Hex())
	}
}
