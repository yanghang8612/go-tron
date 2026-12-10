package state

import (
	"bytes"
	"strconv"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

var (
	benchmarkAccountBytes []byte
	benchmarkAccountProto *corepb.Account
)

func newMapRichJournalAccount(addr tcommon.Address, entries int) *stateObject {
	asset := make(map[string]int64, entries)
	assetV2 := make(map[string]int64, entries)
	latest := make(map[string]int64, entries)
	latestV2 := make(map[string]int64, entries)
	freeUsage := make(map[string]int64, entries)
	freeUsageV2 := make(map[string]int64, entries)
	for i := 0; i < entries; i++ {
		legacyKey := "asset-" + strconv.Itoa(i)
		v2Key := strconv.Itoa(1_000_000 + i)
		value := int64(i + 1)
		asset[legacyKey] = value
		assetV2[v2Key] = value
		latest[legacyKey] = value * 10
		latestV2[v2Key] = value * 10
		freeUsage[legacyKey] = value * 100
		freeUsageV2[v2Key] = value * 100
	}
	account := types.NewAccountFromPB(&corepb.Account{
		Address:                    addr.Bytes(),
		Balance:                    1_000_000_000,
		Asset:                      asset,
		AssetV2:                    assetV2,
		LatestAssetOperationTime:   latest,
		LatestAssetOperationTimeV2: latestV2,
		FreeAssetNetUsage:          freeUsage,
		FreeAssetNetUsageV2:        freeUsageV2,
	})
	obj := newStateObject(addr, account)
	obj.accountKVRoot = tcommon.BytesToHash([]byte{0xaa})
	obj.accountKVGeneration = 17
	obj.codeHash = tcommon.BytesToHash([]byte{0xbb})
	return obj
}

func requireAccountChangeEntry(t testing.TB, entry journalChange) accountChange {
	t.Helper()
	switch change := entry.(type) {
	case accountChange:
		return change
	case *accountChange:
		if change == nil {
			t.Fatalf("journal entry is nil *accountChange")
		}
		return *change
	default:
		t.Fatalf("journal entry type = %T, want accountChange", entry)
		return accountChange{}
	}
}

func TestJournalAccountLatestEnvelopeContainsSameAccountProto(t *testing.T) {
	addr := testAddr(0x7a)
	obj := newMapRichJournalAccount(addr, 8)
	sdb := &StateDB{journal: newJournal()}

	sdb.journalAccount(addr, obj)
	if len(sdb.journal.entries) != 1 {
		t.Fatalf("journal entries = %d, want 1", len(sdb.journal.entries))
	}
	change := requireAccountChangeEntry(t, sdb.journal.entries[0])
	envelope, err := DecodeStateAccountV2(change.prevLatest)
	if err != nil {
		t.Fatalf("decode previous account latest: %v", err)
	}
	if !bytes.Equal(envelope.AccountProto, change.prev) {
		t.Fatal("account protobuf differs between revert and latest-domain pre-images")
	}
	if envelope.AccountKVRoot != EmptyKVRoot {
		t.Fatalf("flat account KV root = %x, want %x", envelope.AccountKVRoot, EmptyKVRoot)
	}
	if envelope.AccountKVGeneration != obj.accountKVGeneration {
		t.Fatalf("account KV generation = %d, want %d", envelope.AccountKVGeneration, obj.accountKVGeneration)
	}
	if envelope.CodeHash != obj.codeHash {
		t.Fatalf("code hash = %x, want %x", envelope.CodeHash, obj.codeHash)
	}
}

func TestJournalAccountDeletedObjectOmitsLatestEnvelope(t *testing.T) {
	for _, tc := range []struct {
		name         string
		deleted      bool
		selfDestruct bool
	}{
		{name: "deleted", deleted: true},
		{name: "self-destructed", selfDestruct: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := testAddr(0x7c)
			obj := newMapRichJournalAccount(addr, 2)
			obj.deleted = tc.deleted
			obj.selfDestructed = tc.selfDestruct
			sdb := &StateDB{journal: newJournal()}

			sdb.journalAccount(addr, obj)
			change := requireAccountChangeEntry(t, sdb.journal.entries[0])
			if len(change.prev) == 0 {
				t.Fatal("revert pre-image must retain the account protobuf")
			}
			if change.prevLatest != nil {
				t.Fatalf("latest-domain pre-image = %x, want nil", change.prevLatest)
			}
		})
	}
}

func TestJournalAccountCoalescesWithinSnapshot(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x7d)
	sdb.GetOrCreateAccount(addr)
	sdb.AddBalance(addr, 100)
	sdb.resetJournal()

	snap := sdb.Snapshot()
	sdb.AddBalance(addr, 10)
	sdb.AddBalance(addr, 20)
	sdb.SetAllowance(addr, 30)
	if got := len(sdb.journal.entries); got != 1 {
		t.Fatalf("journal entries = %d, want one account pre-image", got)
	}
	if got := sdb.GetBalance(addr); got != 130 {
		t.Fatalf("balance before revert = %d, want 130", got)
	}
	sdb.RevertToSnapshot(snap)
	if got := sdb.GetBalance(addr); got != 100 {
		t.Fatalf("balance after revert = %d, want 100", got)
	}
	if got := sdb.GetAllowance(addr); got != 0 {
		t.Fatalf("allowance after revert = %d, want 0", got)
	}
}

func TestJournalAccountNestedSnapshotsKeepIndependentPreimages(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x7e)
	sdb.GetOrCreateAccount(addr)
	sdb.AddBalance(addr, 100)
	sdb.resetJournal()

	outer := sdb.Snapshot()
	sdb.AddBalance(addr, 10)
	inner := sdb.Snapshot()
	sdb.AddBalance(addr, 20)
	sdb.SetAllowance(addr, 30)
	if got := len(sdb.journal.entries); got != 2 {
		t.Fatalf("journal entries = %d, want one per snapshot", got)
	}

	sdb.RevertToSnapshot(inner)
	if got := sdb.GetBalance(addr); got != 110 {
		t.Fatalf("balance after inner revert = %d, want 110", got)
	}
	if got := sdb.GetAllowance(addr); got != 0 {
		t.Fatalf("allowance after inner revert = %d, want 0", got)
	}
	sdb.RevertToSnapshot(outer)
	if got := sdb.GetBalance(addr); got != 100 {
		t.Fatalf("balance after outer revert = %d, want 100", got)
	}
}

func TestJournalAccountRejectsStalePositionAfterRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addrA := testAddr(0x7f)
	addrB := testAddr(0x80)
	for _, addr := range []tcommon.Address{addrA, addrB} {
		sdb.GetOrCreateAccount(addr)
		sdb.AddBalance(addr, 100)
	}
	sdb.resetJournal()

	outer := sdb.Snapshot()
	sdb.AddBalance(addrA, 1)
	inner := sdb.Snapshot()
	sdb.AddBalance(addrA, 2)
	sdb.RevertToSnapshot(inner)

	// Reuse addrA's now-stale journal slot with another account. The position
	// cache must validate the entry's address instead of treating the numeric
	// slot as a hit after the journal grows again.
	sdb.AddBalance(addrB, 3)
	sdb.AddBalance(addrA, 4)
	if got := len(sdb.journal.entries); got != 3 {
		t.Fatalf("journal entries after stale-slot reuse = %d, want 3", got)
	}
	sdb.RevertToSnapshot(outer)
	if got := sdb.GetBalance(addrA); got != 100 {
		t.Fatalf("addrA balance after revert = %d, want 100", got)
	}
	if got := sdb.GetBalance(addrB); got != 100 {
		t.Fatalf("addrB balance after revert = %d, want 100", got)
	}
}

func TestJournalAccountDomainFlushStartsNewPreimageInterval(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x81)
	sdb.GetOrCreateAccount(addr)
	sdb.AddBalance(addr, 100)
	sdb.resetJournal()
	sdb.changeSet.enabled = true
	sdb.changeSet.captureAtCommit = false

	_ = sdb.Snapshot()
	sdb.AddBalance(addr, 10)
	sdb.changeSet.journalMark = sdb.journal.length() // prior tx published
	sdb.AddBalance(addr, 20)
	if got := len(sdb.journal.entries); got != 2 {
		t.Fatalf("journal entries across domain flush = %d, want 2", got)
	}
	second := requireAccountChangeEntry(t, sdb.journal.entries[1])
	prev, err := types.UnmarshalAccount(second.prev, addr)
	if err != nil {
		t.Fatalf("decode second pre-image: %v", err)
	}
	if got := prev.Balance(); got != 110 {
		t.Fatalf("second interval pre-image balance = %d, want 110", got)
	}
}

func TestJournalAccountReusesAndInvalidatesDeterministicProto(t *testing.T) {
	addr := testAddr(0x84)
	obj := newMapRichJournalAccount(addr, 8)
	cached, err := obj.deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}
	sdb := &StateDB{journal: newJournal()}

	sdb.journalAccount(addr, obj)
	change := requireAccountChangeEntry(t, sdb.journal.entries[0])
	if len(change.prev) == 0 || &change.prev[0] != &cached[0] {
		t.Fatal("journal did not reuse the cached deterministic account bytes")
	}
	if obj.accountProto != nil {
		t.Fatal("journal left the account proto cache valid across a mutation")
	}
}

func TestAccountProtoCacheTracksEncodeAndRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x85)
	sdb.GetOrCreateAccount(addr)
	sdb.AddBalance(addr, 100)
	sdb.resetJournal()
	obj := sdb.getStateObject(addr)

	if _, exists, err := encodeAccountLatestObject(obj, true); err != nil || !exists {
		t.Fatalf("prime account proto cache: exists=%v err=%v", exists, err)
	}
	if obj.accountProto == nil {
		t.Fatal("account encoding did not populate the proto cache")
	}

	snap := sdb.Snapshot()
	sdb.AddBalance(addr, 10)
	if obj.accountProto != nil {
		t.Fatal("account mutation did not invalidate the proto cache")
	}
	sdb.RevertToSnapshot(snap)
	obj = sdb.getStateObject(addr)
	if obj.accountProto == nil {
		t.Fatal("account revert did not restore the deterministic proto cache")
	}
	restored, err := types.UnmarshalAccount(obj.accountProto, addr)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Balance() != 100 || obj.account.Balance() != 100 {
		t.Fatalf("restored balances proto=%d object=%d, want 100", restored.Balance(), obj.account.Balance())
	}
}

func TestAccountScalarJournalNestedSnapshotRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x88)
	obj := newMapRichJournalAccount(addr, 8)
	obj.dirtySet = sdb.dirtyObjects
	sdb.stateObjects[addr] = obj
	for key, value := range obj.account.Proto().AssetV2 {
		if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte(key), encodeAccountAuxInt64(value)); err != nil {
			t.Fatal(err)
		}
	}
	sdb.journal = newJournal()
	original, err := obj.deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}

	outer := sdb.Snapshot()
	sdb.AddBalance(addr, 10)
	sdb.SetAllowance(addr, 20)
	sdb.SetNetUsage(addr, 30)
	sdb.SetLatestOperationTime(addr, 40)
	sdb.SetLatestConsumeTime(addr, 50)
	sdb.SetFreeNetUsage(addr, 60)
	sdb.SetLatestConsumeFreeTime(addr, 70)
	sdb.SetNetWindow(addr, 80, true)
	sdb.SetEnergyUsage(addr, 90)
	sdb.SetLatestConsumeTimeForEnergy(addr, 100)
	sdb.SetEnergyWindow(addr, 110, true)
	if got := len(sdb.journal.entries); got != 4 {
		t.Fatalf("outer journal entries = %d, want 1 account scalar + 3 resource KV", got)
	}
	if _, ok := sdb.journal.entries[0].(*accountScalarChange); !ok {
		t.Fatalf("outer journal type = %T, want accountScalarChange", sdb.journal.entries[0])
	}
	for i := 1; i < 4; i++ {
		if _, ok := sdb.journal.entries[i].(*kvChange); !ok {
			t.Fatalf("outer journal entry %d type = %T, want kvChange", i, sdb.journal.entries[i])
		}
	}

	inner := sdb.Snapshot()
	sdb.AddBalance(addr, 1)
	sdb.SetEnergyUsage(addr, 2)
	sdb.SetTRC10Balance(addr, 1_000_001, 999) // journals one split KV pre-image
	sdb.SetNetUsage(addr, 3)                  // covered by the scalar pre-image
	if got := len(sdb.journal.entries); got != 7 {
		t.Fatalf("nested mixed journal entries = %d, want outer 4 + scalar + resource KV + TRC10 KV", got)
	}
	sdb.RevertToSnapshot(inner)
	if got := sdb.GetBalance(addr); got != 1_000_000_010 {
		t.Fatalf("balance after inner revert = %d", got)
	}
	if got := sdb.GetNetUsage(addr); got != 30 {
		t.Fatalf("net usage after inner revert = %d, want 30", got)
	}
	if got := sdb.GetEnergyUsage(addr); got != 90 {
		t.Fatalf("energy usage after inner revert = %d, want 90", got)
	}
	if got := sdb.GetTRC10Balance(addr, 1_000_001); got != 2 {
		t.Fatalf("TRC10 balance after inner revert = %d, want 2", got)
	}

	sdb.RevertToSnapshot(outer)
	restored := sdb.getStateObject(addr)
	got, err := restored.deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, original) {
		t.Fatal("outer revert did not restore the exact deterministic Account bytes")
	}
	if err := sdb.materializeAccountResource(restored); err != nil {
		t.Fatal(err)
	}
	if restored.account.Proto().AccountResource != nil {
		t.Fatal("outer revert did not restore nil AccountResource presence")
	}
}

func TestAccountScalarJournalTransactionBoundaries(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x89)
	obj := newMapRichJournalAccount(addr, 8)
	obj.dirtySet = sdb.dirtyObjects
	sdb.stateObjects[addr] = obj
	original, err := obj.deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}

	block := sdb.Snapshot()
	for tx := int64(1); tx <= 3; tx++ {
		sdb.Snapshot()
		sdb.AddBalance(addr, -tx)
		sdb.SetNetUsage(addr, tx*10)
		sdb.SetEnergyUsage(addr, tx*100)
		sdb.FinalizeTransaction()
	}
	if got := len(sdb.journal.entries); got != 6 {
		t.Fatalf("journal entries across tx boundaries = %d, want 3 scalar + 3 resource KV", got)
	}
	for i, entry := range sdb.journal.entries {
		if i%2 == 0 {
			if _, ok := entry.(*accountScalarChange); !ok {
				t.Fatalf("journal entry %d type = %T, want accountScalarChange", i, entry)
			}
		} else if _, ok := entry.(*kvChange); !ok {
			t.Fatalf("journal entry %d type = %T, want resource kvChange", i, entry)
		}
	}
	sdb.RevertToSnapshot(block)
	got, err := sdb.getStateObject(addr).deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, original) {
		t.Fatal("block revert across transaction boundaries changed Account bytes")
	}
}

func TestAccountScalarJournalHistoryEnabledKeepsFullPreimage(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x8a)
	obj := newMapRichJournalAccount(addr, 8)
	obj.dirtySet = sdb.dirtyObjects
	sdb.stateObjects[addr] = obj
	original, err := obj.deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}
	sdb.changeSet.enabled = true
	sdb.changeSet.captureAtCommit = false

	sdb.Snapshot()
	sdb.AddBalance(addr, -1)
	sdb.SetEnergyUsage(addr, 123)
	if got := len(sdb.journal.entries); got != 2 {
		t.Fatalf("history journal entries = %d, want account + resource KV", got)
	}
	change := requireAccountChangeEntry(t, sdb.journal.entries[0])
	if !bytes.Equal(change.prev, original) {
		t.Fatal("history-enabled scalar write did not retain exact Account pre-image")
	}
	envelope, err := DecodeStateAccountV2(change.prevLatest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(envelope.AccountProto, original) {
		t.Fatal("history-enabled latest pre-image did not retain exact Account bytes")
	}
	if _, ok := sdb.journal.entries[1].(*kvChange); !ok {
		t.Fatalf("history resource journal type = %T, want kvChange", sdb.journal.entries[1])
	}
}

func TestAccountScalarJournalCommitAndRootsMatchFullJournal(t *testing.T) {
	setup := func(t *testing.T) (*StateDB, tcommon.Address, *stateObject) {
		t.Helper()
		sdb := newTestStateDB(t)
		addr := testAddr(0x8b)
		obj := sdb.GetOrCreateAccount(addr)
		obj.account = newMapRichJournalAccount(addr, 8).account.Copy()
		obj.accountDirty = true
		obj.markDirty()
		sdb.resetJournal()
		return sdb, addr, obj
	}
	applyDirect := func(sdb *StateDB, addr tcommon.Address, obj *stateObject) {
		sdb.journalAccount(addr, obj)
		obj.account.SetBalance(obj.account.Balance() - 123)
		obj.account.SetAllowance(456)
		obj.account.SetNetUsage(789)
		obj.account.SetLatestOperationTime(10)
		obj.account.SetLatestConsumeTime(11)
		obj.account.SetFreeNetUsage(12)
		obj.account.SetLatestConsumeFreeTime(13)
		obj.account.SetNetWindow(14, true)
		obj.account.SetEnergyUsage(15)
		obj.account.SetLatestConsumeTimeForEnergy(16)
		obj.account.SetEnergyWindow(17, true)
		if err := sdb.writeAccountResource(obj); err != nil {
			t.Fatal(err)
		}
		obj.markDirty()
	}

	optimized, addr, optimizedObj := setup(t)
	full, _, fullObj := setup(t)
	optimized.Snapshot()
	full.Snapshot()
	optimizedMark := optimized.JournalMark()
	fullMark := full.JournalMark()
	optimized.AddBalance(addr, -123)
	optimized.SetAllowance(addr, 456)
	optimized.SetNetUsage(addr, 789)
	optimized.SetLatestOperationTime(addr, 10)
	optimized.SetLatestConsumeTime(addr, 11)
	optimized.SetFreeNetUsage(addr, 12)
	optimized.SetLatestConsumeFreeTime(addr, 13)
	optimized.SetNetWindow(addr, 14, true)
	optimized.SetEnergyUsage(addr, 15)
	optimized.SetLatestConsumeTimeForEnergy(addr, 16)
	optimized.SetEnergyWindow(addr, 17, true)
	applyDirect(full, addr, fullObj)

	optimizedBytes, err := optimizedObj.deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}
	fullBytes, err := fullObj.deterministicAccountProto()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(optimizedBytes, fullBytes) {
		t.Fatal("optimized and full journal paths produced different Account bytes")
	}
	optimizedJavaRoot, err := optimized.JavaAccountStateRoot(tcommon.Hash{}, optimizedMark)
	if err != nil {
		t.Fatal(err)
	}
	fullJavaRoot, err := full.JavaAccountStateRoot(tcommon.Hash{}, fullMark)
	if err != nil {
		t.Fatal(err)
	}
	if optimizedJavaRoot != fullJavaRoot {
		t.Fatalf("java account roots differ: optimized=%x full=%x", optimizedJavaRoot, fullJavaRoot)
	}
	optimizedRoot, err := optimized.Commit()
	if err != nil {
		t.Fatal(err)
	}
	fullRoot, err := full.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if optimizedRoot != fullRoot {
		t.Fatalf("commitment roots differ: optimized=%x full=%x", optimizedRoot, fullRoot)
	}
}

func BenchmarkJournalAccountMapRich(b *testing.B) {
	addr := testAddr(0x7b)
	obj := newMapRichJournalAccount(addr, 64)
	sdb := &StateDB{journal: newJournal()}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sdb.journal.entries = sdb.journal.entries[:0]
		sdb.journalAccount(addr, obj)
	}
}

func BenchmarkJournalAccountPreimageHistoryEnabled(b *testing.B) {
	addr := testAddr(0x8c)
	obj := newMapRichJournalAccount(addr, 8)
	cached, err := obj.account.MarshalStorageCoreV4()
	if err != nil {
		b.Fatal(err)
	}
	sdb := &StateDB{journal: newJournal()}
	sdb.changeSet.enabled = true
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i&255 == 0 {
			sdb.resetJournal()
		}
		obj.accountProto = cached
		sdb.journalAccountScalars(addr, obj)
	}
}

func BenchmarkJournalAccountMapRichRepeatedSnapshot(b *testing.B) {
	addr := testAddr(0x82)
	obj := newMapRichJournalAccount(addr, 64)
	sdb := &StateDB{journal: newJournal()}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sdb.journal.entries = sdb.journal.entries[:0]
		sdb.snapshots = append(sdb.snapshots[:0], 0)
		clear(sdb.accountJournalPos)
		for range 8 {
			sdb.journalAccount(addr, obj)
		}
	}
}

func BenchmarkJournalAccountMapRichCached(b *testing.B) {
	addr := testAddr(0x86)
	obj := newMapRichJournalAccount(addr, 64)
	cached, err := obj.account.MarshalStorageCoreV4()
	if err != nil {
		b.Fatal(err)
	}
	sdb := &StateDB{journal: newJournal()}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sdb.journal.entries = sdb.journal.entries[:0]
		obj.accountProto = cached
		sdb.journalAccount(addr, obj)
	}
}

// BenchmarkJournalAccountMapRichSmartContractBlock models the account writes
// made by a block of TriggerSmartContract transactions: every transaction has
// its own rollback boundary and updates balance plus bandwidth/energy recovery
// scalars on the same map-rich account.
func BenchmarkJournalAccountMapRichSmartContractBlock(b *testing.B) {
	const txsPerBlock = 32
	addr := testAddr(0x87)
	obj := newMapRichJournalAccount(addr, 64)
	disk := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash(ethtypes.EmptyRootHash), NewDatabase(disk))
	if err != nil {
		b.Fatal(err)
	}
	sdb.stateObjects[addr] = obj
	obj.dirtySet = sdb.dirtyObjects
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sdb.resetJournal()
		clear(sdb.dirtyObjects)
		clear(obj.kvDirty)
		obj.account.SetBalance(1_000_000_000)
		obj.account.SetNetUsage(0)
		obj.account.SetLatestConsumeTime(0)
		obj.account.SetLatestOperationTime(0)
		obj.account.SetFreeNetUsage(0)
		obj.account.SetLatestConsumeFreeTime(0)
		obj.account.SetNetWindow(0, false)
		obj.account.Proto().AccountResource = nil
		obj.accountResourceLoaded = false
		obj.accountProto = nil
		for tx := int64(1); tx <= txsPerBlock; tx++ {
			sdb.Snapshot()
			sdb.AddBalance(addr, -1)
			sdb.SetNetUsage(addr, tx*100)
			sdb.SetLatestConsumeTime(addr, tx)
			sdb.SetLatestOperationTime(addr, tx)
			sdb.SetFreeNetUsage(addr, tx*10)
			sdb.SetLatestConsumeFreeTime(addr, tx)
			sdb.SetEnergyUsage(addr, tx*1_000)
			sdb.SetLatestConsumeTimeForEnergy(addr, tx)
			sdb.SetNetWindow(addr, tx*10_000, true)
			sdb.SetEnergyWindow(addr, tx*20_000, true)
			sdb.FinalizeTransaction()
		}
	}
}

func BenchmarkAccountSnapshotStrategies(b *testing.B) {
	obj := newMapRichJournalAccount(testAddr(0x83), 64)
	b.Run("deterministic-marshal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchmarkAccountBytes, _ = obj.account.Marshal()
		}
	})
	b.Run("marshal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchmarkAccountBytes, _ = proto.Marshal(obj.account.Proto())
		}
	})
	b.Run("clone", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchmarkAccountProto = proto.Clone(obj.account.Proto()).(*corepb.Account)
		}
	})
}

func TestNoOpScalarSettersAndEnergySettlementPreserveStateAndOCC(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash(ethtypes.EmptyRootHash), db)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x9a)
	sdb.GetOrCreateAccount(addr)
	sdb.SetNetUsage(addr, 11)
	sdb.SetLatestOperationTime(addr, 22)
	sdb.SetLatestConsumeTime(addr, 33)
	sdb.SetFreeNetUsage(addr, 44)
	sdb.SetLatestConsumeFreeTime(addr, 55)
	sdb.SetNetWindow(addr, 66, true)
	sdb.SetEnergyUsageWindowAndLatestConsumeTime(addr, 77, 88, 99, true)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Open clean StateDB. First no-op write in a block must STILL journal so
	// JavaAccountStateRoot observes every touched account even on synthetic
	// zero-timestamp chains; once addr has a live Account journal entry in this
	// block, subsequent identical scalar/energy writes across transactions skip
	// redundant journal entries.
	sdb, err = New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	sdb.changeSet.enabled = true
	snap := sdb.Snapshot()
	mark := sdb.journal.length()
	sdb.SetNetUsage(addr, 11)
	if got := sdb.journal.length(); got != mark+1 {
		t.Fatalf("first scalar touch on clean account must journal for JavaAccountStateRoot: got %d entries, want 1", got-mark)
	}
	afterFirst := sdb.journal.length()
	// Start a new tx snapshot (matching subsequent txs in the same block).
	tx2Snap := sdb.Snapshot()
	sdb.SetNetUsage(addr, 11)
	sdb.SetLatestOperationTime(addr, 22)
	sdb.SetLatestConsumeTime(addr, 33)
	sdb.SetFreeNetUsage(addr, 44)
	sdb.SetLatestConsumeFreeTime(addr, 55)
	sdb.SetNetWindow(addr, 66, true)
	sdb.SetEnergyUsageWindowAndLatestConsumeTime(addr, 77, 88, 99, true)
	if got := sdb.journal.length(); got != afterFirst {
		t.Fatalf("expected zero journal entries for repeat no-op scalar/energy writes after live journal entry, got %d", got-afterFirst)
	}
	_ = tx2Snap

	// Reverting the first touch pops the live journal entry; a subsequent no-op
	// touch must journal again so JavaAccountStateRoot never misses addr even
	// though revert leaves obj.accountDirty == true.
	sdb.RevertToSnapshot(snap)
	snapAfterRevert := sdb.Snapshot()
	markAfterRevert := sdb.journal.length()
	sdb.SetLatestOperationTime(addr, 22)
	if got := sdb.journal.length(); got != markAfterRevert+1 {
		t.Fatalf("no-op touch after reverted first touch must journal again for JavaAccountStateRoot: got %d, want 1", got-markAfterRevert)
	}

	// Mutating then repeating the new value must still revert cleanly to original.
	sdb.SetLatestOperationTime(addr, 222)
	sdb.SetLatestOperationTime(addr, 222)
	sdb.SetEnergyUsageWindowAndLatestConsumeTime(addr, 777, 88, 999, true)
	sdb.SetEnergyUsageWindowAndLatestConsumeTime(addr, 777, 88, 999, true)
	sdb.RevertToSnapshot(snapAfterRevert)
	if got := sdb.GetLatestOperationTime(addr); got != 22 {
		t.Fatalf("reverted LatestOperationTime = %d, want 22", got)
	}
	if got := sdb.GetEnergyUsage(addr); got != 77 {
		t.Fatalf("reverted EnergyUsage = %d, want 77", got)
	}

	// With an OCC recorder attached, even identical writes must record field writes.
	var rec TransactionAccessRecorder
	rec.Reset(8)
	sdb.SetTransactionAccessRecorder(&rec)
	sdb.SetLatestOperationTime(addr, 22)
	sdb.SetTransactionAccessRecorder(nil)
	_, hasFields := rec.AccountWriteCoverage(addr)
	if !hasFields {
		t.Fatal("expected OCC field write recorded for SetLatestOperationTime")
	}
}

func TestJournalSlabMultiChunkResetAndRevert(t *testing.T) {
	j := newJournal()
	const total = journalSlabChunkSize*(journalSlabMaxRetained+3) + 7
	addr := testAddr(0x9b)
	ptrs := make([]*accountChange, 0, total)
	for i := 0; i < total; i++ {
		e := j.allocAccountChange(addr, []byte{byte(i)}, nil, false, false, false, false)
		ptrs = append(ptrs, e)
		j.append(e)
		j.append(j.allocAccountScalarChange())
		j.append(j.allocKVChange(addr, "k", false, kvEntry{}))
		j.append(j.allocStorageChange(addr, tcommon.Hash{31: byte(i)}, tcommon.Hash{}, false, false))
	}
	// Verify pointer stability across multi-chunk growth.
	for i, p := range ptrs {
		if len(p.prev) != 1 || p.prev[0] != byte(i) {
			t.Fatalf("slab pointer %d corrupted: prev=%x", i, p.prev)
		}
	}
	// Revert tail entries and reset; retained chunk count must be bounded.
	j.revert(map[tcommon.Address]*stateObject{}, map[tcommon.Address]*types.Witness{}, j.length()-40, false)
	j.reset()
	if len(j.entries) != 0 {
		t.Fatalf("entries len after reset = %d, want 0", len(j.entries))
	}
	if len(j.accountChanges.chunks) != journalSlabMaxRetained {
		t.Fatalf("retained accountChanges chunks = %d, want %d", len(j.accountChanges.chunks), journalSlabMaxRetained)
	}
	if len(j.kvChanges.chunks) != journalSlabMaxRetained {
		t.Fatalf("retained kvChanges chunks = %d, want %d", len(j.kvChanges.chunks), journalSlabMaxRetained)
	}
	// Verify post-reset allocations start cleanly zeroed.
	fresh := j.allocAccountChange(addr, nil, nil, false, false, false, false)
	if fresh.prev != nil || fresh.prevLatest != nil {
		t.Fatalf("reused slab slot retained stale bytes: %+v", fresh)
	}
}

func TestDomainChangeArenaAccountEncodeAndRevertNoDanglingProto(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	sdb, err := New(tcommon.Hash(ethtypes.EmptyRootHash), db)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x9c)
	sdb.GetOrCreateAccount(addr)
	sdb.AddBalance(addr, 1000)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	sdb, err = New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	sdb.SetDomainChangeSetWriterRange(disk, 2, tcommon.Hash{0x02}, 10, 12)
	sdb.changeSet.captureAtCommit = false

	// Tx 1 mutates addr; FlushOrdinal encodes via domainChangeBlockArena.protoScratch
	// without populating a separate heap obj.accountProto.
	_ = sdb.Snapshot()
	mark1 := sdb.JournalMark()
	sdb.AddBalance(addr, 10)
	if _, err := sdb.appendDomainChangesSince(nil, mark1, 10); err != nil {
		t.Fatalf("tx1 domain changes: %v", err)
	}
	sdb.finishDomainChangeFlush()
	if sdb.stateObjects[addr].accountProto != nil {
		t.Fatal("expected domainChangeBlockArena.appendAccountLatest to avoid heap-allocating obj.accountProto")
	}

	// Tx 2 mutates addr (allocating prev from journalLatestArena) and reverts:
	// revert must NOT retain an arena-backed slice in obj.accountProto across resetJournal.
	snap2 := sdb.Snapshot()
	sdb.AddBalance(addr, 20)
	sdb.RevertToSnapshot(snap2)
	if got := sdb.GetBalance(addr); got != 1010 {
		t.Fatalf("reverted balance = %d, want 1010", got)
	}
	if sdb.stateObjects[addr].accountProto != nil {
		t.Fatal("reverted arena-backed accountChange leaked arena slice into obj.accountProto")
	}

	// Commit must still produce a valid, cached post-image proto owned by commit arena.
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if sdb.stateObjects[addr].accountProto == nil || sdb.stateObjects[addr].accountProtoLoaded {
		t.Fatal("committed object missing owned post-image accountProto")
	}
}
