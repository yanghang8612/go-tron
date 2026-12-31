package vm

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
	"unsafe"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestLegacyStorageRowIsNoscan(t *testing.T) {
	var check func(reflect.Type)
	check = func(typ reflect.Type) {
		switch typ.Kind() {
		case reflect.Array:
			check(typ.Elem())
		case reflect.Struct:
			for i := range typ.NumField() {
				check(typ.Field(i).Type)
			}
		case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.Map,
			reflect.String, reflect.Interface, reflect.Chan, reflect.Func:
			t.Fatalf("legacyStorageRow contains GC-scanned type %v", typ)
		}
	}
	check(reflect.TypeOf(legacyStorageRow{}))
	if size := unsafe.Sizeof(legacyStorageRow{}); size > 104 {
		t.Fatalf("legacyStorageRow size = %d, want <= 104", size)
	}
}

func TestLegacyStorageBeforeImageRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name  string
		raw   []byte
		width uint8
	}{
		{"absent", nil, 0},
		{"empty", []byte{}, 1},
		{"one byte", []byte{7}, 2},
		{"leading zero", []byte{0, 7}, 3},
		{"31 bytes", bytes.Repeat([]byte{0x42}, 31), 32},
		{"full word", bytes.Repeat([]byte{0x42}, 32), 33},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasBefore, before32, beforeNon32 := tc.raw != nil, len(tc.raw) == 32, tc.raw
			if before32 {
				beforeNon32 = nil
			}
			row := legacyStorageRow{
				initialValue: tcommon.BytesToHash(tc.raw),
				beforeWidth:  encodeLegacyBeforeWidth(hasBefore, before32, beforeNon32),
			}
			if row.beforeWidth != tc.width {
				t.Fatalf("width = %d, want %d", row.beforeWidth, tc.width)
			}
			has, full, raw := row.decodeBeforeImage()
			if has != hasBefore || full != before32 || !reflect.DeepEqual(raw, beforeNon32) {
				t.Fatalf("decoded (%v, %v, %#v), want (%v, %v, %#v)", has, full, raw, hasBefore, before32, beforeNon32)
			}
		})
	}
}

func TestLegacyStorageRejectsOversizedBeforeImage(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for a 33-byte before-image")
		}
	}()
	encodeLegacyBeforeWidth(true, false, make([]byte, 33))
}

func TestLegacyStorageRejectsFullWordWithoutBefore32(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for a full-word before-image with before32=false")
		}
	}()
	encodeLegacyBeforeWidth(true, false, make([]byte, tcommon.HashLength))
}

func TestLegacyStorageBeforeImageRollback(t *testing.T) {
	tvm := newTestEVM(t)
	defer ReleaseTVM(tvm)
	s := tvm.StateDB
	addr := tcommon.Address{0: 0x41, 20: 0xac}
	slot := tcommon.Hash{31: 1}
	s.CreateAccount(addr, 2)
	key := s.LegacyTVMStorageRowKey(addr, slot)
	raw := []byte{0, 7}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, key[:], raw); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	var rootErr error
	finish := tvm.enterLegacyStorageFrame(s.Snapshot(), &rootErr)
	initial, exists, err := tvm.readLegacyStorage(addr, slot)
	if err != nil || !exists || initial != tcommon.BytesToHash(raw) {
		t.Fatalf("initial read = (%x, %v, %v)", initial, exists, err)
	}
	cache, _ := tvm.legacyStorageCache(addr)
	parent := cache.rows[slot]
	childErr := errors.New("child reverted")
	finishChild := tvm.enterLegacyStorageFrame(s.Snapshot(), &childErr)
	tvm.writeLegacyStorage(addr, slot, tcommon.Hash{31: 9})
	journal := tvm.legacyStorage.journal
	entry := &journal[len(journal)-1]
	if entry.kind != legacyJournalPut || !entry.hadPrev || entry.prevRow != parent {
		t.Fatal("journal did not capture the parent row")
	}
	has, full, before := entry.prevRow.decodeBeforeImage()
	if !has || full || !bytes.Equal(before, raw) {
		t.Fatalf("journal before-image = (%v, %v, %x)", has, full, before)
	}
	before[0] = 0xff
	finishChild()
	restored := cache.rows[slot]
	_, _, before = restored.decodeBeforeImage()
	if restored != parent || !bytes.Equal(before, raw) {
		t.Fatalf("reverted row = %+v, before-image = %x", restored, before)
	}
	// An unchanged logical value must still expand the short physical row.
	tvm.writeLegacyStorage(addr, slot, initial)
	finish()
	got, ok, err := s.GetAccountKV(addr, kvdomains.ContractStorage, key[:])
	if rootErr != nil || err != nil || !ok || !bytes.Equal(got, initial[:]) {
		t.Fatalf("root commit err = %v, physical row = (%x, %v, %v)", rootErr, got, ok, err)
	}
}

func TestLegacyStorageCommitUsesJavaOrderForResolvedRows(t *testing.T) {
	// Stub the physical resolver: no relationship between these ordinary
	// logical words and the fixture row is required or used.
	row := tcommon.Hash{0: 42}
	first, second := tcommon.Hash{31: 1}, tcommon.Hash{31: 2}
	value := tcommon.Hash{31: 3}
	for _, tc := range []struct {
		name                          string
		firstValue, secondValue, want tcommon.Hash
	}{
		{"delete last", tcommon.Hash{}, value, tcommon.Hash{}},
		{"put last", value, tcommon.Hash{}, value},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := newLegacyStorageCache()
			cache.put(first, legacyStorageRow{key: row, value: tc.firstValue, dirty: true})
			cache.put(second, legacyStorageRow{key: row, value: tc.secondValue, dirty: true})
			var got tcommon.Hash
			var writes int
			err := cache.commit(func(write legacyStorageRow) error {
				if write.key != row {
					t.Fatal("unexpected physical key")
				}
				writes++
				got = write.value
				return nil
			})
			// For these words Java HashMap visits word 2 before word 1.
			if err != nil || writes != 2 || got != tc.want {
				t.Fatalf("writes=%d, final row=%x, want=%x, error=%v", writes, got, tc.want, err)
			}
		})
	}
}

func TestLegacyStorageChildCacheAndOuterSnapshot(t *testing.T) {
	tvm := newTestEVM(t)
	addr := tcommon.Address{0: 0x41, 20: 5}
	slot := tcommon.Hash{31: 1}
	first, second := tcommon.Hash{31: 3}, tcommon.Hash{31: 4}
	s := tvm.StateDB
	s.GetOrCreateAccount(addr)
	physical := s.LegacyTVMStorageRowKey(addr, slot)
	if err := s.WriteLegacyTVMStorageRow(addr, physical, first, nil); err != nil {
		t.Fatal(err)
	}
	checkpoint := s.Snapshot()
	var outerErr error
	finish := tvm.enterLegacyStorageFrame(checkpoint, &outerErr)
	if value, exists, err := tvm.readLegacyStorage(addr, slot); err != nil || !exists || value != first {
		t.Fatalf("root read: %x exists=%v err=%v", value, exists, err)
	}

	childErr := errors.New("child reverted")
	finishChild := tvm.enterLegacyStorageFrame(s.Snapshot(), &childErr)
	tvm.writeLegacyStorage(addr, slot, tcommon.Hash{})
	if value, exists, err := tvm.readLegacyStorage(addr, slot); err != nil || !exists || value != (tcommon.Hash{}) {
		t.Fatalf("child zero must remain present: %x exists=%v err=%v", value, exists, err)
	}
	finishChild()
	if value, _, _ := tvm.readLegacyStorage(addr, slot); value != first {
		t.Fatalf("reverted child changed parent cache: %x", value)
	}

	childErr = nil
	finishChild = tvm.enterLegacyStorageFrame(s.Snapshot(), &childErr)
	tvm.writeLegacyStorage(addr, slot, second)
	finishChild()
	if got := s.GetState(addr, slot); got != first {
		t.Fatalf("child published before outer commit: %x", got)
	}
	finish()
	if got := s.GetState(addr, slot); outerErr != nil || got != second {
		t.Fatalf("outer publication = %x, error=%v", got, outerErr)
	}
	s.RevertToSnapshot(checkpoint)
	if got := s.GetState(addr, slot); got != first {
		t.Fatalf("state snapshot did not restore physical row: %x", got)
	}
}

func TestLegacyStorageNestedFramesRevertAndShareParity(t *testing.T) {
	t.Run("deep_revert_and_alias_claim_rollback", func(t *testing.T) {
		tvm := newTestEVMWithConfig(t, TVMConfig{StorageAliasCheck: true})
		addr := tcommon.Address{0: 0x41, 20: 9}
		s1, s2, s3 := tcommon.Hash{31: 1}, tcommon.Hash{31: 2}, tcommon.Hash{31: 3}
		v1, v2, v3 := tcommon.Hash{31: 11}, tcommon.Hash{31: 22}, tcommon.Hash{31: 33}
		s := tvm.StateDB
		s.GetOrCreateAccount(addr)

		var rootErr error
		finishRoot := tvm.enterLegacyStorageFrame(s.Snapshot(), &rootErr)
		tvm.writeLegacyStorage(addr, s1, v1)

		// Depth 2 enters, spawns Depth 3 which writes s2 + succeeds, then Depth 2 reverts.
		d2Err := errors.New("depth 2 reverted")
		finishD2 := tvm.enterLegacyStorageFrame(s.Snapshot(), &d2Err)
		var d3Err error
		finishD3 := tvm.enterLegacyStorageFrame(s.Snapshot(), &d3Err)
		tvm.writeLegacyStorage(addr, s2, v2)
		// Also create a brand-new contract cache only in Depth 3.
		addrNew := tcommon.Address{0: 0x41, 20: 10}
		s.GetOrCreateAccount(addrNew)
		tvm.writeLegacyStorage(addrNew, s3, v3)
		finishD3()
		// Before Depth 2 reverts, Depth 3's writes are visible.
		if got, ok := tvm.lookupLegacyStorage(addr, s2); !ok || got != v2 {
			t.Fatalf("expected s2 visible before depth 2 revert: %x ok=%v", got, ok)
		}
		if got, ok := tvm.lookupLegacyStorage(addrNew, s3); !ok || got != v3 {
			t.Fatalf("expected addrNew visible before depth 2 revert: %x ok=%v", got, ok)
		}
		finishD2()

		// After Depth 2 reverts, BOTH Depth 3's s2 and addrNew must be completely undone.
		if _, ok := tvm.lookupLegacyStorage(addr, s2); ok {
			t.Fatal("s2 leaked past reverted depth 2")
		}
		if _, ok := tvm.lookupLegacyStorage(addrNew, s3); ok {
			t.Fatal("addrNew leaked past reverted depth 2")
		}
		if got, ok := tvm.lookupLegacyStorage(addr, s1); !ok || got != v1 {
			t.Fatalf("root s1 corrupted: %x ok=%v", got, ok)
		}
		// Depth 2B reverts a read claim on a missing slot; subsequent read must still succeed.
		d2bErr := errors.New("depth 2b reverted")
		finishD2b := tvm.enterLegacyStorageFrame(s.Snapshot(), &d2bErr)
		if _, exists, err := tvm.readLegacyStorage(addr, s2); err != nil || exists {
			t.Fatalf("unexpected d2b read: exists=%v err=%v", exists, err)
		}
		finishD2b()
		if len(tvm.legacyStorage.caches[addr].owners) != 0 {
			t.Fatalf("reverted claim leaked into parent owners: %v", tvm.legacyStorage.caches[addr].owners)
		}

		finishRoot()
		if rootErr != nil {
			t.Fatalf("root commit err: %v", rootErr)
		}
		if got := s.GetState(addr, s1); got != v1 {
			t.Fatalf("final s1 = %x, want %x", got, v1)
		}
		if got := s.GetState(addr, s2); got != (tcommon.Hash{}) {
			t.Fatalf("final s2 = %x, want zero", got)
		}
		if got := s.GetState(addrNew, s3); got != (tcommon.Hash{}) {
			t.Fatalf("final addrNew s3 = %x, want zero", got)
		}
	})

	t.Run("share_legacy_storage_semantics", func(t *testing.T) {
		tvm := newTestEVMWithConfig(t, TVMConfig{ShareLegacyStorage: true})
		addr := tcommon.Address{0: 0x41, 20: 11}
		addrChildOnly := tcommon.Address{0: 0x41, 20: 12}
		slot := tcommon.Hash{31: 1}
		v1, v2 := tcommon.Hash{31: 5}, tcommon.Hash{31: 6}
		s := tvm.StateDB
		s.GetOrCreateAccount(addr)
		s.GetOrCreateAccount(addrChildOnly)

		var rootErr error
		finishRoot := tvm.enterLegacyStorageFrame(s.Snapshot(), &rootErr)
		tvm.writeLegacyStorage(addr, slot, v1)

		childErr := errors.New("child reverted")
		finishChild := tvm.enterLegacyStorageFrame(s.Snapshot(), &childErr)
		// Mutating inherited cache survives child revert under ShareLegacyStorage.
		tvm.writeLegacyStorage(addr, slot, v2)
		// Creating a new cache inside the reverted child is still discarded.
		tvm.writeLegacyStorage(addrChildOnly, slot, v2)
		finishChild()

		if got, ok := tvm.lookupLegacyStorage(addr, slot); !ok || got != v2 {
			t.Fatalf("shared cache write did not survive child revert: %x ok=%v", got, ok)
		}
		if _, ok := tvm.lookupLegacyStorage(addrChildOnly, slot); ok {
			t.Fatal("child-only cache leaked on revert under ShareLegacyStorage")
		}
		finishRoot()
		if rootErr != nil {
			t.Fatalf("root err: %v", rootErr)
		}
		if got := s.GetState(addr, slot); got != v2 {
			t.Fatalf("final shared slot = %x, want %x", got, v2)
		}
		if got := s.GetState(addrChildOnly, slot); got != (tcommon.Hash{}) {
			t.Fatalf("final child-only slot = %x, want zero", got)
		}
	})
}

func TestLegacyStorageCollisionOrderMatchesReferenceAcrossNestedCopies(t *testing.T) {
	// Simulate 20 slots (forcing Java HashMap resizes) across nested child frames
	// with skipped intermediate depths and physical row collisions, verifying our
	// lazy orderOps replay produces the EXACT same publication order as eager
	// copyForChild() + javaHashMap.
	refHM := newLegacyJavaHashMap()
	copyRef := func(hm *javaHashMap[tcommon.Hash]) *javaHashMap[tcommon.Hash] {
		next := newLegacyJavaHashMap()
		for _, k := range hm.iterationOrder() {
			next.put(k)
		}
		return next
	}

	tvm := newTestEVM(t)
	addr := tcommon.Address{0: 0x41, 20: 15}
	tvm.StateDB.GetOrCreateAccount(addr)
	sharedPhys := tcommon.Hash{0: 0x77}

	var rootErr error
	finishRoot := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &rootErr)
	rootCache, _ := tvm.legacyStorageCache(addr)
	for i := 1; i <= 14; i++ {
		slot := tcommon.Hash{31: byte(i)}
		dirty := i == 3 || i == 11
		row := legacyStorageRow{key: sharedPhys, value: tcommon.Hash{30: byte(i)}, dirty: dirty}
		rootCache.put(slot, row)
		refHM.put(slot)
	}

	// Depth 2 skips addr; Depth 3 touches addr (2 copyForChild transitions).
	var d2Err error
	finishD2 := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &d2Err)
	var d3Err error
	finishD3 := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &d3Err)
	d3Cache, rec := tvm.legacyStorageCache(addr)
	if !rec {
		t.Fatal("expected depth 3 to record mutations")
	}
	refHM = copyRef(copyRef(refHM))
	for i := 15; i <= 20; i++ {
		slot := tcommon.Hash{31: byte(i)}
		row := legacyStorageRow{key: sharedPhys, value: tcommon.Hash{30: byte(i)}, dirty: i == 17}
		tvm.legacyStorage.journal = append(tvm.legacyStorage.journal, legacyJournalEntry{
			kind:         legacyJournalPut,
			cache:        d3Cache,
			slot:         slot,
			prevOrderLen: len(d3Cache.orderOps),
			prevDirtyLen: len(d3Cache.dirtySlots),
		})
		d3Cache.put(slot, row)
		refHM.put(slot)
	}
	finishD3()

	// Depth 3B touches addr, adds a colliding slot, then REVERTS (must not alter orderOps!).
	d3bErr := errors.New("revert")
	finishD3b := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &d3bErr)
	d3bCache, _ := tvm.legacyStorageCache(addr)
	revSlot := tcommon.Hash{31: 99}
	tvm.legacyStorage.journal = append(tvm.legacyStorage.journal, legacyJournalEntry{
		kind:         legacyJournalPut,
		cache:        d3bCache,
		slot:         revSlot,
		prevOrderLen: len(d3bCache.orderOps),
		prevDirtyLen: len(d3bCache.dirtySlots),
	})
	d3bCache.put(revSlot, legacyStorageRow{key: sharedPhys, value: tcommon.Hash{30: 99}, dirty: true})
	finishD3b()

	finishD2()

	var gotOrder []tcommon.Hash
	if err := rootCache.commit(func(row legacyStorageRow) error {
		gotOrder = append(gotOrder, row.value)
		return nil
	}); err != nil {
		t.Fatalf("commit: %v", err)
	}

	var wantOrder []tcommon.Hash
	for _, slot := range refHM.iterationOrder() {
		if row := rootCache.rows[slot]; row.dirty {
			wantOrder = append(wantOrder, row.value)
		}
	}
	if len(gotOrder) != len(wantOrder) {
		t.Fatalf("len(gotOrder)=%d != len(wantOrder)=%d", len(gotOrder), len(wantOrder))
	}
	for i := range wantOrder {
		if gotOrder[i] != wantOrder[i] {
			t.Fatalf("order[%d] = %x, want %x", i, gotOrder[i], wantOrder[i])
		}
	}
	finishRoot()
}

func TestLegacyStorageSingleAndMultiContractLazyCachesAndRollback(t *testing.T) {
	tvm := newTestEVM(t)
	defer ReleaseTVM(tvm)

	addrA := tcommon.Address{0: 0x41, 20: 0xa1}
	addrB := tcommon.Address{0: 0x41, 20: 0xb2}
	tvm.StateDB.GetOrCreateAccount(addrA)
	tvm.StateDB.GetOrCreateAccount(addrB)
	slot1 := tcommon.Hash{31: 1}
	slot2 := tcommon.Hash{31: 2}
	valA := tcommon.Hash{30: 0xaa}
	valB := tcommon.Hash{30: 0xbb}

	var rootErr error
	finishRoot := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &rootErr)
	tvm.writeLegacyStorage(addrA, slot1, valA)
	if len(tvm.legacyStorage.caches) != 0 {
		t.Fatalf("expected single-contract tx to keep caches map empty, got len=%d", len(tvm.legacyStorage.caches))
	}
	if got, ok := tvm.lookupLegacyStorage(addrA, slot1); !ok || got != valA {
		t.Fatalf("single-contract lookupLegacyStorage = (%x, %v), want (%x, true)", got, ok, valA)
	}

	// Child frame touches second contract -> promotes caches map, then reverts.
	var childErr error = errStorageTestRevert
	finishChild := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &childErr)
	tvm.writeLegacyStorage(addrB, slot2, valB)
	if len(tvm.legacyStorage.caches) != 2 {
		t.Fatalf("expected multi-contract tx to populate caches map, got len=%d", len(tvm.legacyStorage.caches))
	}
	if got, ok := tvm.lookupLegacyStorage(addrB, slot2); !ok || got != valB {
		t.Fatalf("multi-contract lookupLegacyStorage(B) = (%x, %v), want (%x, true)", got, ok, valB)
	}
	finishChild()

	if _, ok := tvm.lookupLegacyStorage(addrB, slot2); ok {
		t.Fatal("expected reverted contract B slot to vanish")
	}
	if got, ok := tvm.lookupLegacyStorage(addrA, slot1); !ok || got != valA {
		t.Fatalf("post-child-revert lookupLegacyStorage(A) = (%x, %v), want (%x, true)", got, ok, valA)
	}

	finishRoot()

	// Verify A committed to StateDB while B did not.
	physA := tvm.StateDB.LegacyTVMStorageRowKey(addrA, slot1)
	gotA, _, _, _, existsA, err := tvm.StateDB.ReadLegacyTVMStorageRow(addrA, slot1, physA)
	if err != nil || !existsA || gotA != valA {
		t.Fatalf("committed A row = (%x, %v, %v), want (%x, true, nil)", gotA, existsA, err, valA)
	}
	physB := tvm.StateDB.LegacyTVMStorageRowKey(addrB, slot2)
	_, _, _, _, existsB, err := tvm.StateDB.ReadLegacyTVMStorageRow(addrB, slot2, physB)
	if err != nil || existsB {
		t.Fatalf("reverted B row should not exist, exists=%v err=%v", existsB, err)
	}
}

var errStorageTestRevert = &storageTestRevertError{}

type storageTestRevertError struct{}

func (*storageTestRevertError) Error() string { return "test revert" }

func BenchmarkLegacyStorageNestedCalls(b *testing.B) {
	tvm := newTestEVM(b)
	defer ReleaseTVM(tvm)
	addr := tcommon.Address{0: 0x41, 20: 7}
	tvm.StateDB.GetOrCreateAccount(addr)
	slots := make([]tcommon.Hash, 16)
	for i := range slots {
		slots[i] = tcommon.Hash{31: byte(i + 1)}
		phys := tvm.StateDB.LegacyTVMStorageRowKey(addr, slots[i])
		_ = tvm.StateDB.WriteLegacyTVMStorageRow(addr, phys, tcommon.Hash{30: byte(i + 1)}, nil)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var rootErr error
		finishRoot := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &rootErr)
		for _, sl := range slots {
			_, _, _ = tvm.readLegacyStorage(addr, sl)
		}
		for c := 0; c < 4; c++ {
			var childErr error
			finishChild := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &childErr)
			_, _, _ = tvm.readLegacyStorage(addr, slots[c])
			tvm.writeLegacyStorage(addr, slots[c], tcommon.Hash{29: byte(i + c)})
			finishChild()
		}
		finishRoot()
	}
}

func TestLegacyStorageBatchedCommitNoOpSkipAndOCCParity(t *testing.T) {
	tvm := newTestEVM(t)
	defer ReleaseTVM(tvm)
	addr := tcommon.Address{0: 0x41, 20: 0xc1}
	tvm.StateDB.CreateAccount(addr, 2)
	slot := tcommon.Hash{31: 0x42}
	orig := tcommon.Hash{31: 0x01}
	temp := tcommon.Hash{31: 0x02}
	phys := tvm.StateDB.LegacyTVMStorageRowKey(addr, slot)
	if err := tvm.StateDB.WriteLegacyTVMStorageRow(addr, phys, orig, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tvm.StateDB.Commit(); err != nil {
		t.Fatal(err)
	}

	// Simulate ReentrancyGuard (1 -> 2 -> 1) without OCC recorder: root commit
	// must skip journaling/dirtying StateDB for the unchanged 32-byte physical row.
	markBefore := tvm.StateDB.JournalMark()
	var rootErr error
	finish := tvm.enterLegacyStorageFrame(tvm.StateDB.Snapshot(), &rootErr)
	val, exists, err := tvm.readLegacyStorage(addr, slot)
	if err != nil || !exists || val != orig {
		t.Fatalf("initial read = (%x, %v, %v), want %x", val, exists, err, orig)
	}
	if width := tvm.legacyStorage.lastCache.rows[slot].beforeWidth; width != 33 {
		t.Fatalf("full-width row encoded as %d, want 33", width)
	}
	tvm.writeLegacyStorage(addr, slot, temp)
	tvm.writeLegacyStorage(addr, slot, orig)
	finish()
	if rootErr != nil {
		t.Fatalf("root commit err: %v", rootErr)
	}
	if got := tvm.StateDB.JournalMark(); got != markBefore {
		t.Fatalf("expected 0 journal entries for unchanged 1->2->1 writeback, got %d", got-markBefore)
	}
	if gotVal, _, _, _, gotEx, err := tvm.StateDB.ReadLegacyTVMStorageRow(addr, slot, phys); err != nil || !gotEx || gotVal != orig {
		t.Fatalf("post-writeback read = (%x, %v, %v), want %x", gotVal, gotEx, err, orig)
	}
}

func TestLegacyTVMStorageCommitterErrorAndDeletedAccountParity(t *testing.T) {
	tvm := newTestEVM(t)
	defer ReleaseTVM(tvm)
	addr := tcommon.Address{0: 0x41, 20: 0xc2}
	tvm.StateDB.CreateAccount(addr, 2)
	slot := tcommon.Hash{31: 0x51}
	orig := tcommon.Hash{31: 0x07}
	phys := tvm.StateDB.LegacyTVMStorageRowKey(addr, slot)
	if err := tvm.StateDB.WriteLegacyTVMStorageRow(addr, phys, orig, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tvm.StateDB.Commit(); err != nil {
		t.Fatal(err)
	}

	// Deleting the account leaves a deleted tombstone in StateDB; a subsequent
	// non-zero WriteRow must recreate the account identically to
	// WriteLegacyTVMStorageRow (and fastNoOp must not skip recreation).
	tvm.StateDB.DeleteAccount(addr)
	if tvm.StateDB.Exist(addr) {
		t.Fatal("expected deleted account before WriteRow")
	}
	c := tvm.StateDB.BeginLegacyTVMStorageCommit(addr, true)
	if err := c.WriteRow(phys, orig, orig, true, true, nil); err != nil {
		t.Fatalf("WriteRow on deleted account: %v", err)
	}
	if !tvm.StateDB.Exist(addr) {
		t.Fatal("WriteRow failed to recreate deleted account on non-zero write")
	}
	if _, err := tvm.StateDB.Commit(); err != nil {
		t.Fatalf("Commit recreated account: %v", err)
	}
	if gotVal, _, _, _, gotEx, err := tvm.StateDB.ReadLegacyTVMStorageRow(addr, slot, phys); err != nil || !gotEx || gotVal != orig {
		t.Fatalf("post-recreate ReadLegacyTVMStorageRow = (%x, %v, %v), want %x", gotVal, gotEx, err, orig)
	}
}

func TestLegacyStorageCacheRetainHeavyAndSmallReset(t *testing.T) {
	c := newLegacyStorageCache()
	// Populate 64 slots (> old 28 cap, <= new 224 cap) and verify table is retained.
	for i := 0; i < 64; i++ {
		var slot tcommon.Hash
		slot[31] = byte(i)
		c.putNewClean(slot, legacyStorageRow{key: slot, value: slot})
	}
	if len(c.rows) != 64 {
		t.Fatalf("len(rows) = %d, want 64", len(c.rows))
	}
	c.reset()
	if len(c.rows) != 0 {
		t.Fatalf("len(rows) after heavy reset = %d, want 0", len(c.rows))
	}

	// Small 4-slot tx (e.g. USDT transfer) on retained map uses O(k) delete reset.
	for i := 0; i < 4; i++ {
		var slot tcommon.Hash
		slot[31] = byte(100 + i)
		c.putNewClean(slot, legacyStorageRow{key: slot, value: slot})
	}
	c.reset()
	if len(c.rows) != 0 || len(c.orderOps) != 0 {
		t.Fatalf("len after small reset = rows:%d ops:%d, want 0/0", len(c.rows), len(c.orderOps))
	}

	// Verify steady-state 64-slot clean populate + reset allocates 0 bytes.
	var slots [64]tcommon.Hash
	for i := range slots {
		slots[i][31] = byte(i)
	}
	allocs := testing.AllocsPerRun(50, func() {
		for i := range slots {
			c.putNewClean(slots[i], legacyStorageRow{key: slots[i], value: slots[i]})
		}
		c.reset()
	})
	if allocs != 0 {
		t.Fatalf("steady-state 64-slot putNewClean+reset allocs = %.1f, want 0", allocs)
	}

	// Oversized spike (> legacyStorageMaxRetainMapRows) must drop and replace the oversized table.
	preSpikePtr := reflect.ValueOf(c.rows).Pointer()
	for i := 0; i <= legacyStorageMaxRetainMapRows+4; i++ {
		var slot tcommon.Hash
		slot[30] = byte(i >> 8)
		slot[31] = byte(i)
		c.putNewClean(slot, legacyStorageRow{key: slot, value: slot})
	}
	c.reset()
	if len(c.rows) != 0 || c.rowsHighWater != 0 {
		t.Fatalf("post-spike reset rows=%d highWater=%d, want 0/0", len(c.rows), c.rowsHighWater)
	}
	if reflect.ValueOf(c.rows).Pointer() == preSpikePtr {
		t.Fatal("expected post-spike reset to replace oversized map instance")
	}

	// High-water rollback to len==0 (e.g. reverted nested child) must still
	// clear tombstones without silently doubling on subsequent inserts.
	for i := 0; i < 96; i++ {
		var slot tcommon.Hash
		slot[31] = byte(i)
		c.putNewClean(slot, legacyStorageRow{key: slot, value: slot})
	}
	for i := 0; i < 96; i++ {
		var slot tcommon.Hash
		slot[31] = byte(i)
		delete(c.rows, slot)
	}
	c.orderOps = c.orderOps[:0]
	c.reset()
	if len(c.rows) != 0 || c.rowsHighWater != 0 {
		t.Fatalf("post-rollback reset rows=%d highWater=%d", len(c.rows), c.rowsHighWater)
	}

	// c.owners retains its tighter legacyStorageMaxRetainOwnerRows cap (28).
	for i := 0; i <= legacyStorageMaxRetainOwnerRows+2; i++ {
		var row, slot tcommon.Hash
		row[31] = byte(i)
		slot[31] = byte(i)
		c.claim(row, slot)
	}
	c.reset()
	if c.owners != nil {
		t.Fatalf("expected c.owners to drop above cap %d", legacyStorageMaxRetainOwnerRows)
	}
}

func BenchmarkLegacyStorageCacheReset(b *testing.B) {
	b.Run("heavy64", func(b *testing.B) {
		c := newLegacyStorageCache()
		var slots [64]tcommon.Hash
		for i := range slots {
			slots[i][31] = byte(i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := range slots {
				c.putNewClean(slots[j], legacyStorageRow{key: slots[j], value: slots[j]})
			}
			c.reset()
		}
	})
	b.Run("small4_on_retained64", func(b *testing.B) {
		c := newLegacyStorageCache()
		for i := 0; i < 64; i++ {
			var s tcommon.Hash
			s[31] = byte(i)
			c.putNewClean(s, legacyStorageRow{key: s, value: s})
		}
		c.reset()
		var slots [4]tcommon.Hash
		for i := range slots {
			slots[i][31] = byte(200 + i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := range slots {
				c.putNewClean(slots[j], legacyStorageRow{key: slots[j], value: slots[j]})
			}
			c.reset()
		}
	})
}

func TestLegacyStoragePushFinishFrameZeroAllocs(t *testing.T) {
	tvm := newTestEVM(t)
	defer ReleaseTVM(tvm)
	// Warm up pooled legacyStorageState once.
	var warmErr error
	mark := tvm.pushLegacyStorageFrame()
	tvm.finishLegacyStorageFrame(mark, 0, &warmErr, true)

	allocs := testing.AllocsPerRun(100, func() {
		var rootErr error
		rootCompleted := false
		rootMark := tvm.pushLegacyStorageFrame()
		defer func() {
			tvm.finishLegacyStorageFrame(rootMark, 0, &rootErr, rootCompleted)
		}()
		var childErr error
		childCompleted := false
		childMark := tvm.pushLegacyStorageFrame()
		func() {
			defer func() {
				tvm.finishLegacyStorageFrame(childMark, 0, &childErr, childCompleted)
			}()
			childCompleted = true
		}()
		rootCompleted = true
	})
	if allocs != 0 {
		t.Fatalf("pushLegacyStorageFrame + finishLegacyStorageFrame allocated %.1f times, want 0", allocs)
	}
}

func BenchmarkLegacyStorageFramePushFinish(b *testing.B) {
	tvm := newTestEVM(b)
	defer ReleaseTVM(tvm)
	var warmErr error
	m := tvm.pushLegacyStorageFrame()
	tvm.finishLegacyStorageFrame(m, 0, &warmErr, true)

	b.Run("PushFinish", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var outErr error
			done := true
			mark := tvm.pushLegacyStorageFrame()
			func() {
				defer func() {
					tvm.finishLegacyStorageFrame(mark, 0, &outErr, done)
				}()
			}()
		}
	})
	b.Run("EnterClosure", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var outErr error
			done := true
			func() {
				defer tvm.enterLegacyStorageFrame(0, &outErr, &done)()
			}()
		}
	})
}
