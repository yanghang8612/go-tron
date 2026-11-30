package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

var (
	benchmarkAccountKVCommitPlan *accountKVCommitPlan
	benchmarkKVEntries           []kvEntry
	benchmarkKVLookupEntry       kvEntry
	benchmarkKVLookupFound       bool
	benchmarkPendingLookupValue  accountKVLatestPending
	benchmarkPendingLookupFound  bool
)

type countingAccountKVLatestReader struct {
	reads int
	value []byte
	found bool
}

type countingGenerationBatchReader struct {
	pointReads int
	batchReads int
	values     map[string][]byte
}

func (r *countingGenerationBatchReader) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	return r.KVLatest(owner, 0, domain, key)
}

func (r *countingGenerationBatchReader) KVLatest(_ tcommon.Address, _ uint64, _ kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	r.pointReads++
	value, ok := r.values[string(key)]
	return append([]byte(nil), value...), ok, nil
}

func (r *countingGenerationBatchReader) KVLatestBatch(_ tcommon.Address, _ uint64, _ kvdomains.KVDomain, keys [][]byte) (map[string][]byte, error) {
	r.batchReads++
	out := make(map[string][]byte, len(keys))
	for _, key := range keys {
		if value, ok := r.values[string(key)]; ok {
			out[string(key)] = append([]byte(nil), value...)
		}
	}
	return out, nil
}

func (r *countingAccountKVLatestReader) GetLatest(_ tcommon.Address, _ kvdomains.KVDomain, _ []byte) ([]byte, bool, error) {
	r.reads++
	return append([]byte(nil), r.value...), r.found, nil
}

type countingAccountKVIterator struct {
	iterations int
	entries    map[string][]byte
}

func (i *countingAccountKVIterator) DomainIterate(_ tcommon.Address, _ kvdomains.KVDomain, prefix []byte, fn statedomains.IterateFunc) error {
	i.iterations++
	for key, value := range i.entries {
		if !bytes.HasPrefix([]byte(key), prefix) {
			continue
		}
		cont, err := fn([]byte(key), append([]byte(nil), value...))
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func TestFreshAccountKVSkipsDurablePreimageReads(t *testing.T) {
	beforePoint := accountKVFreshPointReadsAvoidedCounter.Snapshot().Count()
	beforePreimage := accountKVFreshPreimageReadsAvoidedCounter.Snapshot().Count()
	sdb := newTestStateDB(t)
	addr := testAddr(0x14)
	domain := kvdomains.SystemReward
	reader := &countingAccountKVLatestReader{value: []byte("stale-durable-value"), found: true}
	sdb.setAccountKVLatestView(reader, nil)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if got, ok, err := sdb.GetAccountKV(addr, domain, []byte("missing")); err != nil || ok || got != nil {
		t.Fatalf("fresh public read = %q ok=%v err=%v, want absent", got, ok, err)
	}
	if got, ok, err := sdb.getAccountKVForDecoding(addr, domain, []byte("missing")); err != nil || ok || got != nil {
		t.Fatalf("fresh decoding read = %q ok=%v err=%v, want absent", got, ok, err)
	}
	if got, err := sdb.GetAccountKVBatch(addr, domain, [][]byte{[]byte("missing"), []byte("also-missing")}); err != nil || len(got) != 0 {
		t.Fatalf("fresh batch read = %v err=%v, want empty", got, err)
	}

	if err := sdb.SetAccountKV(addr, domain, []byte("created"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	entry, ok := lookupKVEntry(sdb.getStateObject(addr).kvDirty, domain, []byte("created"))
	if !ok || !entry.prevLoaded || entry.prevExists {
		t.Fatalf("fresh put entry = %+v ok=%v, want a known-absent durable pre-image", entry, ok)
	}
	journalLen := sdb.journal.length()
	if err := sdb.SetAccountKV(addr, domain, []byte("created"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if sdb.journal.length() != journalLen {
		t.Fatal("same-value dirty put appended a journal entry")
	}
	if got, err := sdb.GetAccountKVBatch(addr, domain, [][]byte{[]byte("created"), []byte("missing")}); err != nil || string(got["created"]) != "v1" || len(got) != 1 {
		t.Fatalf("fresh mixed batch read = %v err=%v, want only created=v1", got, err)
	}

	// An untouched key cannot exist in this generation, so deleting it is also
	// a no-op. In particular, the stale value exposed by the test reader must
	// neither trigger a read nor create a tombstone.
	if err := sdb.DeleteAccountKV(addr, domain, []byte("never-written")); err != nil {
		t.Fatal(err)
	}
	if _, ok := lookupKVEntry(sdb.getStateObject(addr).kvDirty, domain, []byte("never-written")); ok {
		t.Fatal("fresh missing delete staged a tombstone")
	}
	if reader.reads != 0 {
		t.Fatalf("fresh-generation durable reads = %d, want 0", reader.reads)
	}
	if got := accountKVFreshPointReadsAvoidedCounter.Snapshot().Count() - beforePoint; got != 5 {
		t.Fatalf("fresh point-read counter delta = %d, want 5", got)
	}
	if got := accountKVFreshPreimageReadsAvoidedCounter.Snapshot().Count() - beforePreimage; got != 2 {
		t.Fatalf("fresh preimage-read counter delta = %d, want 2", got)
	}
}

func TestGetAccountKVBatchUsesGenerationBatchReader(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x15)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	obj := sdb.getStateObject(addr)
	obj.created = false
	obj.accountKVGeneration = 7
	reader := &countingGenerationBatchReader{values: map[string][]byte{
		"one": []byte("value-one"),
		"two": []byte("value-two"),
	}}
	sdb.setAccountKVLatestView(reader, nil)

	got, err := sdb.GetAccountKVBatch(addr, kvdomains.SystemDynamicProperty, [][]byte{[]byte("one"), []byte("missing"), []byte("two")})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got["one"], []byte("value-one")) || !bytes.Equal(got["two"], []byte("value-two")) || len(got) != 2 {
		t.Fatalf("batch values = %q", got)
	}
	if reader.batchReads != 1 || reader.pointReads != 0 {
		t.Fatalf("batch/point reads = %d/%d, want 1/0", reader.batchReads, reader.pointReads)
	}
}

func TestFreshAccountKVShortcutMatchesExplicitAbsentCommitRoot(t *testing.T) {
	run := func(t *testing.T, shortcut bool) tcommon.Hash {
		t.Helper()
		sdb := newTestStateDB(t)
		addr := testAddr(0x1e)
		sdb.CreateAccount(addr, corepb.AccountType_Normal)
		writes := []struct {
			domain kvdomains.KVDomain
			key    []byte
			value  []byte
		}{
			{domain: kvdomains.SystemReward, key: []byte("a"), value: []byte("one")},
			{domain: kvdomains.SystemReward, key: []byte("b"), value: nil},
			{domain: kvdomains.ContractRuntimeState, key: []byte("c"), value: []byte("three")},
		}
		for _, write := range writes {
			var err error
			if shortcut {
				err = sdb.SetAccountKV(addr, write.domain, write.key, write.value)
			} else {
				err = sdb.setAccountKVWithPrev(addr, write.domain, write.key, write.value, true, nil, false, true)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		root, err := sdb.Commit()
		if err != nil {
			t.Fatal(err)
		}
		// Empty-but-present is the edge case where an absent pre-image must not
		// be mistaken for a no-op delete.
		if got, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemReward, []byte("b")); err != nil || !ok || len(got) != 0 {
			t.Fatalf("empty present row = %x ok=%v err=%v", got, ok, err)
		}
		return root
	}

	shortcutRoot := run(t, true)
	explicitAbsentRoot := run(t, false)
	if shortcutRoot != explicitAbsentRoot {
		t.Fatalf("fresh shortcut root = %x, explicit-absent root = %x", shortcutRoot, explicitAbsentRoot)
	}
}

func TestFreshAccountKVCommitGeneratedDeletesSkipDurableReads(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x17)
	reader := &countingAccountKVLatestReader{value: []byte("stale-contract-row"), found: true}
	sdb.setAccountKVLatestView(reader, nil)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	obj := sdb.getStateObject(addr)
	if !obj.created || !obj.contractMetaDirty {
		t.Fatalf("fresh object flags: created=%v contractMetaDirty=%v", obj.created, obj.contractMetaDirty)
	}

	plan := new(accountCommitPlan)
	if err := sdb.prepareAccountCommitPlan(addr, obj, plan); err != nil {
		t.Fatal(err)
	}
	defer releaseAccountKVCommitPlan(plan.kvPlan)
	if reader.reads != 0 {
		t.Fatalf("fresh commit-generated durable reads = %d, want 0", reader.reads)
	}
	if plan.hadKVDirty || plan.kvPlan != nil {
		t.Fatalf("known-absent metadata cleanup staged KV work: hadDirty=%v plan=%+v", plan.hadKVDirty, plan.kvPlan)
	}
}

func TestFreshAccountKVIterationSkipsDurableAndSortsDirtyOverlay(t *testing.T) {
	beforeIterators := accountKVFreshPrefixIteratorsAvoidedCounter.Snapshot().Count()
	sdb := newTestStateDB(t)
	addr := testAddr(0x1d)
	domain := kvdomains.SystemReward
	iterator := &countingAccountKVIterator{entries: map[string][]byte{
		"p/stale": []byte("durable"),
	}}
	sdb.setAccountKVLatestView(nil, iterator)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	for key, value := range map[string]string{
		"p/c": "3",
		"p/a": "1",
		"p/b": "2",
	} {
		if err := sdb.SetAccountKV(addr, domain, []byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sdb.DeleteAccountKV(addr, domain, []byte("p/b")); err != nil {
		t.Fatal(err)
	}
	var got []string
	if err := sdb.IterateAccountKV(addr, domain, []byte("p/"), func(key, value []byte) (bool, error) {
		got = append(got, string(key)+"="+string(value))
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if iterator.iterations != 0 {
		t.Fatalf("fresh-generation durable iterations = %d, want 0", iterator.iterations)
	}
	if got := accountKVFreshPrefixIteratorsAvoidedCounter.Snapshot().Count() - beforeIterators; got != 1 {
		t.Fatalf("fresh prefix-iterator counter delta = %d, want 1", got)
	}
	if want := []string{"p/a=1", "p/c=3"}; !slices.Equal(got, want) {
		t.Fatalf("fresh dirty iteration = %v, want %v", got, want)
	}
}

func TestFreshAccountKVShortcutPreservesSnapshotRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x15)
	domain := kvdomains.SystemReward
	reader := &countingAccountKVLatestReader{value: []byte("impossible"), found: true}
	sdb.setAccountKVLatestView(reader, nil)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)

	snapshot := sdb.Snapshot()
	if err := sdb.SetAccountKV(addr, domain, []byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	sdb.RevertToSnapshot(snapshot)
	if _, ok := lookupKVEntry(sdb.getStateObject(addr).kvDirty, domain, []byte("k")); ok {
		t.Fatal("snapshot revert retained fresh-generation write")
	}
	if obj := sdb.getStateObject(addr); obj == nil || !obj.created {
		t.Fatalf("snapshot revert lost fresh-generation marker: obj=%+v", obj)
	}
	if err := sdb.SetAccountKV(addr, domain, []byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := sdb.GetAccountKV(addr, domain, []byte("k")); err != nil || !ok || string(got) != "v2" {
		t.Fatalf("post-revert value = %q ok=%v err=%v, want v2", got, ok, err)
	}
	if reader.reads != 0 {
		t.Fatalf("fresh-generation durable reads across revert = %d, want 0", reader.reads)
	}
}

func TestCommittedAccountKVStillReadsForNoopDetection(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x16)
	domain := kvdomains.SystemReward
	key := []byte("k")
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	reader := &countingAccountKVLatestReader{value: []byte("same"), found: true}
	sdb.setAccountKVLatestView(reader, nil)
	journalLen := sdb.journal.length()
	if err := sdb.SetAccountKV(addr, domain, key, []byte("same")); err != nil {
		t.Fatal(err)
	}
	if reader.reads != 1 || sdb.journal.length() != journalLen || len(sdb.getStateObject(addr).kvDirty) != 0 {
		t.Fatalf("committed same-value put: reads=%d journal=%d/%d dirty=%d, want one read and no mutation", reader.reads, sdb.journal.length(), journalLen, len(sdb.getStateObject(addr).kvDirty))
	}
	reader.found = false
	if err := sdb.DeleteAccountKV(addr, domain, []byte("missing")); err != nil {
		t.Fatal(err)
	}
	if reader.reads != 2 || len(sdb.getStateObject(addr).kvDirty) != 0 {
		t.Fatalf("committed missing delete: reads=%d dirty=%d, want one additional read and no mutation", reader.reads, len(sdb.getStateObject(addr).kvDirty))
	}
}

func TestRecreatedAccountKVGenerationSkipsOldDurableRowsAcrossRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x18)
	domain := kvdomains.ContractRuntimeState
	key := []byte("incarnation-key")
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, domain, key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	sdb.DeleteAccount(addr)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// The reader deliberately exposes the old incarnation's row. A recreated
	// object must not consult it because generation 1 is a new, empty namespace.
	reader := &countingAccountKVLatestReader{value: []byte("old"), found: true}
	sdb.setAccountKVLatestView(reader, nil)
	snapshot := sdb.Snapshot()
	if err := sdb.SetAccountKV(addr, domain, key, []byte("new-reverted")); err != nil {
		t.Fatal(err)
	}
	if obj := sdb.getStateObject(addr); obj == nil || !obj.created || obj.accountKVGeneration != 1 {
		t.Fatalf("first recreate object = %+v, want created generation 1", obj)
	}
	sdb.RevertToSnapshot(snapshot)
	if obj := sdb.getStateObject(addr); obj == nil || !obj.deleted || obj.accountKVGeneration != 0 {
		t.Fatalf("reverted recreate object = %+v, want deleted generation 0", obj)
	}
	if err := sdb.SetAccountKV(addr, domain, key, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.DeleteAccountKV(addr, domain, []byte("missing-in-new-generation")); err != nil {
		t.Fatal(err)
	}
	if reader.reads != 0 {
		t.Fatalf("recreated-generation durable reads = %d, want 0", reader.reads)
	}

	// Restore the real latest view before committing and verify both physical
	// generations: the old row remains archival data, while live state uses the
	// newly written generation-1 row.
	sdb.setAccountKVLatestView(nil, nil)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	disk := sdb.db.DiskDB()
	if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, domain, key); err != nil || !ok || string(got) != "old" {
		t.Fatalf("generation-0 row = %q ok=%v err=%v, want old", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 1, domain, key); err != nil || !ok || string(got) != "new" {
		t.Fatalf("generation-1 row = %q ok=%v err=%v, want new", got, ok, err)
	}
	if generation, ok, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !ok || generation != 1 {
		t.Fatalf("persisted generation = %d ok=%v err=%v, want 1", generation, ok, err)
	}
}

func TestResetAccountKVGenerationSkipsOldDurableRows(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x1b)
	domain := kvdomains.SystemReward
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, domain, []byte("old"), []byte("old-value")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, []byte("old-metadata")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	snapshot := sdb.Snapshot()
	if err := sdb.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	obj := sdb.getStateObject(addr)
	if obj.created || !obj.accountKVGenerationDirty || obj.accountKVGeneration != 1 {
		t.Fatalf("reset object flags: created=%v generationDirty=%v generation=%d", obj.created, obj.accountKVGenerationDirty, obj.accountKVGeneration)
	}

	reader := &countingAccountKVLatestReader{value: []byte("old-value"), found: true}
	iterator := &countingAccountKVIterator{entries: map[string][]byte{"old": []byte("old-value")}}
	sdb.setAccountKVLatestView(reader, iterator)
	if got, ok, err := sdb.GetAccountKV(addr, domain, []byte("old")); err != nil || ok || got != nil {
		t.Fatalf("reset-generation old-key read = %q ok=%v err=%v, want absent", got, ok, err)
	}
	if got, ok, err := sdb.GetContractMetadataBytes(addr); err != nil || ok || got != nil {
		t.Fatalf("reset-generation contract metadata = %q ok=%v err=%v, want absent", got, ok, err)
	}
	if err := sdb.SetAccountKV(addr, domain, []byte("new"), []byte("new-value")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.DeleteAccountKV(addr, domain, []byte("missing")); err != nil {
		t.Fatal(err)
	}
	if reader.reads != 0 {
		t.Fatalf("reset-generation durable reads = %d, want 0", reader.reads)
	}
	var resetEntries []string
	if err := sdb.IterateAccountKV(addr, domain, nil, func(key, value []byte) (bool, error) {
		resetEntries = append(resetEntries, string(key)+"="+string(value))
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if iterator.iterations != 0 || !slices.Equal(resetEntries, []string{"new=new-value"}) {
		t.Fatalf("reset-generation iteration = %v durableIterations=%d, want only new and zero scans", resetEntries, iterator.iterations)
	}
	sdb.RevertToSnapshot(snapshot)
	obj = sdb.getStateObject(addr)
	if obj.accountKVGenerationDirty || obj.accountKVGeneration != 0 {
		t.Fatalf("reverted reset flags: generationDirty=%v generation=%d", obj.accountKVGenerationDirty, obj.accountKVGeneration)
	}
	if got, ok, err := sdb.GetAccountKV(addr, domain, []byte("old")); err != nil || !ok || string(got) != "old-value" {
		t.Fatalf("reverted reset old-key read = %q ok=%v err=%v, want old-value", got, ok, err)
	}
	if reader.reads != 1 {
		t.Fatalf("reverted reset durable reads = %d, want 1", reader.reads)
	}
	var revertedEntries []string
	if err := sdb.IterateAccountKV(addr, domain, nil, func(key, value []byte) (bool, error) {
		revertedEntries = append(revertedEntries, string(key)+"="+string(value))
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if iterator.iterations != 1 || !slices.Equal(revertedEntries, []string{"old=old-value"}) {
		t.Fatalf("reverted reset iteration = %v durableIterations=%d, want old and one scan", revertedEntries, iterator.iterations)
	}
}

func TestFreshAccountKVShortcutPreservesHistoryAsOf(t *testing.T) {
	f := newHistoryFixture(t)
	addr := testAddr(0x19)
	domain := kvdomains.SystemReward
	key := []byte("fresh-history")
	f.applyBlock(tcommon.Hash{0x01}, func(s *StateDB) {
		if err := s.SetAccountKV(addr, domain, key, []byte("v1")); err != nil {
			t.Fatal(err)
		}
	})
	f.applyBlock(tcommon.Hash{0x02}, func(s *StateDB) {
		if err := s.SetAccountKV(addr, domain, key, []byte("v2")); err != nil {
			t.Fatal(err)
		}
	})
	f.applyBlock(tcommon.Hash{0x03}, func(s *StateDB) {
		if err := s.DeleteAccountKV(addr, domain, key); err != nil {
			t.Fatal(err)
		}
	})
	var firstPut *rawdb.StateDomainChange
	for _, change := range collectStateDomainChanges(t, f.disk, 1) {
		if change.FlatDomain == rawdb.StateFlatDomainKVLatest && change.Owner == addr && change.Domain == domain && bytes.Equal(change.Key, key) {
			firstPut = change
			break
		}
	}
	if firstPut == nil || firstPut.Generation != 0 || firstPut.PrevExists || len(firstPut.Prev) != 0 || firstPut.NextExists {
		t.Fatalf("fresh first-put history = %+v, want generation-0 absent preimage", firstPut)
	}

	for _, test := range []struct {
		block  uint64
		value  string
		exists bool
	}{
		{block: 1, value: "v1", exists: true},
		{block: 2, value: "v2", exists: true},
		{block: 3, exists: false},
	} {
		got, ok, err := f.state.GetAccountKVAsOf(addr, domain, key, test.block, f.head)
		if err != nil || ok != test.exists || (ok && string(got) != test.value) {
			t.Fatalf("as-of block %d = %q ok=%v err=%v, want %q ok=%v", test.block, got, ok, err, test.value, test.exists)
		}
	}
}

func TestFreshAccountKVJournalFallbackUsesKnownAbsentPreimage(t *testing.T) {
	sdb := newTestStateDB(t)
	disk := sdb.db.DiskDB()
	addr := testAddr(0x1c)
	domain := kvdomains.AccountAssetV2
	key := []byte("1000001")
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	reader := &countingAccountKVLatestReader{value: encodeAccountAuxInt64(999), found: true}
	sdb.setAccountKVLatestView(reader, nil)

	begin, end, err := rawdb.NextStateTxRange(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	sdb.BeginDomainChangeJournalCapture(disk, 1, tcommon.Hash{0x01}, begin, end)
	mark := sdb.DomainChangeJournalMark()
	if err := sdb.setAccountAuxValueUnconditional(addr, domain, key, 77); err != nil {
		t.Fatal(err)
	}
	changes, err := sdb.collectDomainChangesSince(mark, end)
	if err != nil {
		t.Fatal(err)
	}
	if reader.reads != 0 {
		t.Fatalf("fresh journal fallback durable reads = %d, want 0", reader.reads)
	}

	var found *rawdb.StateDomainChange
	for _, change := range changes {
		if change.FlatDomain == rawdb.StateFlatDomainKVLatest && change.Owner == addr && change.Domain == domain && bytes.Equal(change.Key, key) {
			found = change
			break
		}
	}
	if found == nil || found.PrevExists || found.Prev != nil || !found.NextExists || !bytes.Equal(found.Next, encodeAccountAuxInt64(77)) {
		t.Fatalf("fresh journal change = %+v, want absent -> 77", found)
	}
}

func TestFreshAccountKVShortcutSurvivesCopyAndDeepAsyncCommit(t *testing.T) {
	base := newTestStateDB(t)
	addr := testAddr(0x1a)
	domain := kvdomains.SystemReward
	key := []byte("copied-fresh")
	base.CreateAccount(addr, corepb.AccountType_Normal)

	copyState, err := base.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if obj := copyState.getStateObject(addr); obj == nil || !obj.created {
		t.Fatalf("copied object = %+v, want fresh-generation marker", obj)
	}
	reader := &countingAccountKVLatestReader{value: []byte("impossible"), found: true}
	copyState.setAccountKVLatestView(reader, nil)
	if err := copyState.SetAccountKV(addr, domain, key, []byte("value")); err != nil {
		t.Fatal(err)
	}
	if reader.reads != 0 {
		t.Fatalf("copied fresh-generation durable reads = %d, want 0", reader.reads)
	}

	// NewCommitScope installs the production pending latest view. DeepAsync plus
	// deferred fold exercises the depth>2 commit ownership/lifetime path while
	// the copied created marker supplies the pre-image decision above.
	scope := copyState.NewCommitScope()
	defer scope.Close()
	copyState.SetDeferFold(true)
	zeroRoot, _, err := copyState.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 1, DeepAsync: true})
	if err != nil {
		t.Fatal(err)
	}
	if zeroRoot != (tcommon.Hash{}) || !scope.latestWriter.deepAsync {
		t.Fatalf("deep async commit = root %x deep=%v, want deferred zero root/deep=true", zeroRoot, scope.latestWriter.deepAsync)
	}
	captured := copyState.TakeCapturedFold()
	if captured == nil {
		t.Fatal("deep async commit did not capture a fold")
	}
	root, err := captured.Fold(copyState.accountKVIndex())
	if err != nil {
		t.Fatal(err)
	}
	// The captured fold is in the private atomic layer until its successful
	// scope publication, just as the canonical worker promotes its layer.
	if err = scope.FlushLatest(); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(copyState.db.DiskDB())
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt != root {
		t.Fatalf("deep-async fold root = %x, rebuilt latest root = %x", root, rebuilt)
	}
	reopened, err := New(root, copyState.db)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := reopened.GetAccountKV(addr, domain, key); err != nil || !ok || string(got) != "value" {
		t.Fatalf("deep-async copied value = %q ok=%v err=%v, want value", got, ok, err)
	}
}

func TestKVEntryArenaKeepsValuesStableAcrossChunksAndReset(t *testing.T) {
	sdb := new(StateDB)
	firstInput := bytes.Repeat([]byte{0x31}, kvEntryArenaChunkSize-2)
	first := sdb.newKVEntry(firstInput, false)
	firstWant := append([]byte(nil), first.val...)
	firstInput[0] = 0xff
	if !bytes.Equal(first.val, firstWant) {
		t.Fatal("first entry aliases caller input")
	}
	if cap(first.val) != len(first.val) || cap(first.wrapped) != len(first.wrapped) {
		t.Fatalf("first entry capacity val=%d/%d wrapped=%d/%d, want cap-limited views", len(first.val), cap(first.val), len(first.wrapped), cap(first.wrapped))
	}

	// This entry cannot fit in the first chunk and forces a rollover. The first
	// entry must retain its former backing array unchanged.
	secondHash := mutationTestHash(0x72)
	second := sdb.newKVHashEntry(secondHash, false)
	if !bytes.Equal(first.val, firstWant) || !bytes.Equal(second.val, secondHash[:]) {
		t.Fatal("arena rollover changed an existing entry")
	}

	prevInput := []byte("durable-pre-image")
	sdb.setKVEntryPrev(&second, prevInput, true)
	prevInput[0] = 'x'
	if string(second.prev) != "durable-pre-image" || cap(second.prev) != len(second.prev) {
		t.Fatalf("arena pre-image = %q cap=%d/%d", second.prev, len(second.prev), cap(second.prev))
	}
	replacement := kvEntry{}
	replacement.inheritPrev(second)
	if len(replacement.prev) == 0 || &replacement.prev[0] != &second.prev[0] {
		t.Fatal("replacement did not share immutable pre-image")
	}

	sdb.kvEntryArena.reset()
	_ = sdb.newKVEntry([]byte("next block"), false)
	if !bytes.Equal(first.val, firstWant) || string(replacement.prev) != "durable-pre-image" {
		t.Fatal("arena reset invalidated slices retained by entries")
	}
}

func TestKVEntryArenaResetsAfterSuccessfulCommit(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		name := "synchronous"
		if deferred {
			name = "deferred"
		}
		t.Run(name, func(t *testing.T) {
			sdb := newTestStateDB(t)
			owner := testAddr(0x6f)
			sdb.CreateAccount(owner, corepb.AccountType_Normal)
			if err := sdb.SetAccountKV(owner, kvdomains.SystemDelegation, []byte("arena-key"), []byte("arena-value")); err != nil {
				t.Fatal(err)
			}
			if len(sdb.kvEntryArena.chunk) == 0 {
				t.Fatal("dirty KV write did not allocate from arena")
			}
			sdb.SetDeferFold(deferred)
			var scope *CommitScope
			if deferred {
				scope = sdb.NewCommitScope()
				defer scope.Discard()
			}
			if _, _, err := sdb.commitWithStatsOptions(CommitOptions{}, scope); err != nil {
				t.Fatal(err)
			}
			if sdb.kvEntryArena.chunk != nil {
				t.Fatal("successful commit retained current arena chunk")
			}
			if deferred {
				captured := sdb.TakeCapturedFold()
				if captured == nil {
					t.Fatal("deferred commit did not capture fold")
				}
				if _, err := captured.Fold(sdb.accountKVIndex()); err != nil {
					t.Fatal(err)
				}
				if err := scope.FlushLatest(); err != nil {
					t.Fatal(err)
				}
			}
			got, ok, err := sdb.GetAccountKV(owner, kvdomains.SystemDelegation, []byte("arena-key"))
			if err != nil || !ok || string(got) != "arena-value" {
				t.Fatalf("committed value = %q ok=%v err=%v", got, ok, err)
			}
		})
	}
}

func BenchmarkKVEntryBatch(b *testing.B) {
	const count = 256
	value := mutationTestHash(0x5a)
	b.Run("heap", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			entries := make([]kvEntry, count)
			for i := range entries {
				entries[i] = newKVHashEntry(value, false)
			}
			benchmarkKVEntries = entries
		}
	})
	b.Run("arena", func(b *testing.B) {
		sdb := new(StateDB)
		b.ReportAllocs()
		for b.Loop() {
			entries := make([]kvEntry, count)
			for i := range entries {
				entries[i] = sdb.newKVHashEntry(value, false)
			}
			benchmarkKVEntries = entries
			sdb.kvEntryArena.reset()
		}
	})
}

func TestStageStorageCommitWithPrevPreservesGenericSemantics(t *testing.T) {
	sdb := new(StateDB)
	rowKey := mutationTestHash(0x51)
	previous := mutationTestHash(0x61)
	next := mutationTestHash(0x62)

	absent := new(stateObject)
	if staged := sdb.stageStorageCommitWithPrev(absent, rowKey, tcommon.Hash{}, true, storageOrigin{loaded: true}); staged {
		t.Fatal("delete of absent storage row staged")
	}
	if len(absent.kvDirty) != 0 {
		t.Fatalf("absent delete dirty entries = %d, want 0", len(absent.kvDirty))
	}

	unchanged := new(stateObject)
	if staged := sdb.stageStorageCommitWithPrev(unchanged, rowKey, previous, false, storageOrigin{value: previous, exists: true, loaded: true}); staged {
		t.Fatal("unchanged storage value staged")
	}

	obj := new(stateObject)
	origin := storageOrigin{value: previous, exists: true, loaded: true}
	if staged := sdb.stageStorageCommitWithPrev(obj, rowKey, next, false, origin); !staged {
		t.Fatal("changed storage value was not staged")
	}
	mk := kvCompositeHashKeyString(kvdomains.ContractStorage, rowKey)
	entry := obj.kvDirty[mk]
	if entry.deleted || !bytes.Equal(entry.val, next[:]) || !entry.prevLoaded || !entry.prevExists || !bytes.Equal(entry.prev, previous[:]) {
		t.Fatalf("staged put = %+v, want next value with durable pre-image", entry)
	}
	// The generic commit helper treats an already-dirty row as staged even when
	// the current value repeats; preserve that accounting behavior.
	if staged := sdb.stageStorageCommitWithPrev(obj, rowKey, next, false, origin); !staged {
		t.Fatal("repeated dirty storage value was not staged")
	}
	if staged := sdb.stageStorageCommitWithPrev(obj, rowKey, tcommon.Hash{}, true, origin); !staged {
		t.Fatal("dirty storage delete was not staged")
	}
	entry = obj.kvDirty[mk]
	if !entry.deleted || !entry.prevLoaded || !entry.prevExists || !bytes.Equal(entry.prev, previous[:]) {
		t.Fatalf("staged delete = %+v, want tombstone with original pre-image", entry)
	}
}

func TestStageStorageCommitArenaKeepsEveryCompositeKeyStable(t *testing.T) {
	sdb := new(StateDB)
	obj := new(stateObject)
	arena := make([]byte, 0, 1)
	const count = 128

	for i := 0; i < count; i++ {
		rowKey := mutationTestHash(byte(i + 1))
		value := mutationTestHash(byte(i + 129))
		if staged := sdb.stageStorageCommitWithPrevArena(obj, rowKey, value, false, storageOrigin{loaded: true}, &arena); !staged {
			t.Fatalf("key %d was not staged", i)
		}
	}
	for i := 0; i < count; i++ {
		rowKey := mutationTestHash(byte(i + 1))
		value := mutationTestHash(byte(i + 129))
		entry, ok := obj.kvDirty[kvCompositeHashKeyString(kvdomains.ContractStorage, rowKey)]
		if !ok || !bytes.Equal(entry.val, value[:]) {
			t.Fatalf("key %d lost after arena growth: ok=%t value=%x", i, ok, entry.val)
		}
	}
}

func BenchmarkAccountKVStageAndPrepareBatch(b *testing.B) {
	const count = 256
	keys := make([][]byte, count)
	value := bytes.Repeat([]byte{0x42}, 32)
	for i := range keys {
		keys[i] = make([]byte, 32)
		binary.BigEndian.PutUint64(keys[i][24:], uint64(i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		obj := new(stateObject)
		for _, key := range keys {
			obj.stageKV(kvdomains.ContractStorage, key, value)
		}
		plan, err := new(StateDB).prepareAccountKVCommitPlan(obj)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkAccountKVCommitPlan = plan
		releaseAccountKVCommitPlan(plan)
		obj.releaseKVDirty()
	}
}

func TestAccountKVCommitPlanPoolClearsReferences(t *testing.T) {
	obj := new(stateObject)
	obj.stageKV(kvdomains.ContractStorage, []byte("old-key"), []byte("old-value"))
	plan, err := new(StateDB).prepareAccountKVCommitPlan(obj)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.items) != 1 || plan.pooledItems == nil || !plan.pooledPlan {
		t.Fatalf("plan items=%d pooledItems=%v pooledPlan=%v, want one fully pooled plan", len(plan.items), plan.pooledItems != nil, plan.pooledPlan)
	}
	releaseAccountKVCommitPlan(plan)
	reused, handle := borrowAccountKVCommitItems(1)
	reused = reused[:1]
	if reused[0].logicalKey != nil || reused[0].entry.val != nil || reused[0].entry.wrapped != nil || reused[0].entry.prev != nil {
		t.Fatal("reused plan item retained prior references")
	}
	clear(reused)
	*handle = reused[:0]
	accountKVCommitItemsPool.Put(handle)
}

func TestAccountKVCommitPlanPoolRejectsOversizedSlice(t *testing.T) {
	items, handle := borrowAccountKVCommitItems(maxPooledKVCommitItems + 1)
	if handle != nil || cap(items) < maxPooledKVCommitItems+1 {
		t.Fatalf("oversized borrow cap=%d pooled=%v", cap(items), handle != nil)
	}
}

func BenchmarkAccountKVDirtyLookup(b *testing.B) {
	key := bytes.Repeat([]byte{0x7f}, 32)
	obj := new(stateObject)
	obj.stageKV(kvdomains.ContractStorage, key, []byte("value"))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		benchmarkKVLookupEntry, benchmarkKVLookupFound = lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, key)
	}
}

func TestAccountKVLatestPendingLookupKeyDoesNotAllocate(t *testing.T) {
	owner := testAddr(0x7d)
	logicalKey := bytes.Repeat([]byte{0x42}, 48)
	want := accountKVLatestPending{value: []byte("value"), number: 9}
	pending := map[accountKVLatestPendingMapKey]accountKVLatestPending{
		accountKVLatestPendingKey(owner, 7, kvdomains.SystemReward, logicalKey): want,
	}
	lookup := func() {
		benchmarkPendingLookupValue, benchmarkPendingLookupFound = pending[accountKVLatestPendingLookupKey(owner, 7, kvdomains.SystemReward, logicalKey)]
	}
	lookup()
	if !benchmarkPendingLookupFound || !bytes.Equal(benchmarkPendingLookupValue.value, want.value) {
		t.Fatal("borrowed pending key did not match the owned map key")
	}
	if allocs := testing.AllocsPerRun(1000, lookup); allocs != 0 {
		t.Fatalf("pending lookup allocated %.2f objects, want zero", allocs)
	}
}

func BenchmarkAccountKVLatestPendingLookup(b *testing.B) {
	owner := testAddr(0x7e)
	logicalKey := bytes.Repeat([]byte{0x24}, 48)
	pending := map[accountKVLatestPendingMapKey]accountKVLatestPending{
		accountKVLatestPendingKey(owner, 7, kvdomains.SystemReward, logicalKey): {value: []byte("value")},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		benchmarkPendingLookupValue, benchmarkPendingLookupFound = pending[accountKVLatestPendingLookupKey(owner, 7, kvdomains.SystemReward, logicalKey)]
	}
}

func BenchmarkAccountKVSetDirty(b *testing.B) {
	key := bytes.Repeat([]byte{0x7f}, 32)
	b.Run("noop", func(b *testing.B) {
		sdb := newTestStateDB(b)
		owner := testAddr(0x19)
		if err := sdb.setAccountKV(owner, kvdomains.ContractStorage, key, []byte{1}, false); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := sdb.setAccountKV(owner, kvdomains.ContractStorage, key, []byte{1}, false); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("changed", func(b *testing.B) {
		sdb := newTestStateDB(b)
		owner := testAddr(0x1a)
		if err := sdb.setAccountKV(owner, kvdomains.ContractStorage, key, []byte{0}, false); err != nil {
			b.Fatal(err)
		}
		var value [1]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; b.Loop(); i++ {
			value[0] = byte(i&1) + 1
			if err := sdb.setAccountKV(owner, kvdomains.ContractStorage, key, value[:], false); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkAccountKVJournalChanged(b *testing.B) {
	sdb := newTestStateDB(b)
	owner := testAddr(0x1b)
	key := bytes.Repeat([]byte{0x6a}, 32)
	if err := sdb.SetAccountKV(owner, kvdomains.ContractStorage, key, []byte{0}); err != nil {
		b.Fatal(err)
	}
	sdb.resetJournal()
	var value [1]byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		value[0] = byte(i&1) + 1
		if err := sdb.SetAccountKV(owner, kvdomains.ContractStorage, key, value[:]); err != nil {
			b.Fatal(err)
		}
		sdb.resetJournal()
	}
}

func TestKVChangePoolClearsReleasedJournalReferences(t *testing.T) {
	sdb := newTestStateDB(t)
	owner := testAddr(0x1c)
	key := []byte("pooled-journal-key")
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.resetJournal()
	if err := sdb.SetAccountKV(owner, kvdomains.ContractStorage, key, []byte("value")); err != nil {
		t.Fatal(err)
	}
	if len(sdb.journal.entries) != 1 {
		t.Fatalf("journal entries = %d, want 1", len(sdb.journal.entries))
	}
	change, ok := sdb.journal.entries[0].(*kvChange)
	if !ok {
		t.Fatalf("journal entry type = %T, want *kvChange", sdb.journal.entries[0])
	}
	sdb.resetJournal()
	if change.mapKey != "" || change.prevEntry.val != nil || change.prevEntry.wrapped != nil || change.prevEntry.prev != nil {
		t.Fatal("released kvChange retained key or entry slices")
	}
	got, exists, err := sdb.GetAccountKV(owner, kvdomains.ContractStorage, key)
	if err != nil || !exists || string(got) != "value" {
		t.Fatalf("dirty value after journal recycle = %q exists=%v err=%v", got, exists, err)
	}
}

func TestKVCompositeKeyStringOwnsInputAndPreservesLayout(t *testing.T) {
	key := []byte("logical-key")
	mapKey := kvCompositeKeyString(kvdomains.ContractStorage, key)
	key[0] = 'X'
	bytesView := ownedStringBytes(mapKey)
	if len(bytesView) != 2+len("logical-key") || binary.BigEndian.Uint16(bytesView[:2]) != uint16(kvdomains.ContractStorage) || string(bytesView[2:]) != "logical-key" {
		t.Fatalf("composite map key = %x", bytesView)
	}
}

func TestStateDBKVCompositeKeyStringSurvivesArenaRolloverAndReset(t *testing.T) {
	sdb := new(StateDB)
	key := []byte("arena-logical-key")
	mapKey := sdb.kvCompositeKeyString(kvdomains.ContractStorage, key)
	key[0] = 'X'
	_ = sdb.newKVEntry(bytes.Repeat([]byte{0x7a}, kvEntryArenaChunkSize), false)
	sdb.kvEntryArena.reset()
	_ = sdb.newKVEntry([]byte("next-block"), false)
	composite := ownedStringBytes(mapKey)
	if len(composite) != 2+len("arena-logical-key") || binary.BigEndian.Uint16(composite[:2]) != uint16(kvdomains.ContractStorage) || string(composite[2:]) != "arena-logical-key" {
		t.Fatalf("arena composite map key = %x", composite)
	}
}

func TestAccountKVSetGet(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x11)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("set: %v", err)
	}
	got, ok, err := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k1"))
	if err != nil || !ok || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("get = (%q,%v,%v), want (v1,true,nil)", got, ok, err)
	}
}

func TestAccountKVDecodingReadBorrowsButPublicReadOwnsDirtyValue(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x12)
	key := []byte("ownership")
	if err := sdb.SetAccountKV(addr, kvdomains.ContractStorage, key, []byte("value")); err != nil {
		t.Fatalf("set: %v", err)
	}

	borrowed, ok, err := sdb.getAccountKVForDecoding(addr, kvdomains.ContractStorage, key)
	if err != nil || !ok || string(borrowed) != "value" {
		t.Fatalf("borrowed get = (%q,%v,%v)", borrowed, ok, err)
	}
	owned, ok, err := sdb.GetAccountKV(addr, kvdomains.ContractStorage, key)
	if err != nil || !ok || string(owned) != "value" {
		t.Fatalf("owned get = (%q,%v,%v)", owned, ok, err)
	}
	if &borrowed[0] == &owned[0] {
		t.Fatal("public GetAccountKV exposed dirty overlay storage")
	}
	owned[0] = 'X'
	again, _, _ := sdb.getAccountKVForDecoding(addr, kvdomains.ContractStorage, key)
	if string(again) != "value" {
		t.Fatalf("mutating public result changed dirty state: %q", again)
	}
}

func TestAccountKVDomainIsolation(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x11)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("a"))
	_ = sdb.SetAccountKV(addr, kvdomains.ContractStorage, []byte("k"), []byte("b"))
	g1, _, _ := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"))
	g2, _, _ := sdb.GetAccountKV(addr, kvdomains.ContractStorage, []byte("k"))
	if !bytes.Equal(g1, []byte("a")) || !bytes.Equal(g2, []byte("b")) {
		t.Fatalf("domain isolation broken: %q %q", g1, g2)
	}
}

func TestAccountKVDelete(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x11)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v"))
	if err := sdb.DeleteAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok, _ := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); ok {
		t.Fatal("key should be absent after delete")
	}
}

func TestAccountKVUnregisteredDomain(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x11)
	if err := sdb.SetAccountKV(addr, kvdomains.KVDomain(0x0099), []byte("k"), []byte("v")); err == nil {
		t.Fatal("set with unregistered domain must error")
	}
}

func TestAccountKVSnapshotRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x11)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v1"))
	snap := sdb.Snapshot()
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v2"))
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k2"), []byte("x"))
	sdb.RevertToSnapshot(snap)
	if g, ok, _ := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); !ok || !bytes.Equal(g, []byte("v1")) {
		t.Fatalf("k after revert = %q, want v1", g)
	}
	if _, ok, _ := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k2")); ok {
		t.Fatal("k2 should be gone after revert")
	}
}

func TestAccountKVRootMovesAndPersists(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x11)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	root0, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit0: %v", err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("set: %v", err)
	}
	root1, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit1: %v", err)
	}
	if root1 == root0 {
		t.Fatal("KV write did not move the full state root")
	}
	reopened, err := New(root1, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if g, ok, _ := reopened.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); !ok || string(g) != "v" {
		t.Fatalf("persisted get = %q,%v, want v,true", g, ok)
	}
}

func TestAccountKVCommitWithStatsReportsKVWork(t *testing.T) {
	sdb := newTestStateDB(t)
	addr1 := testAddr(0x21)
	addr2 := testAddr(0x22)
	if err := sdb.SetAccountKV(addr1, kvdomains.SystemDynamicProperty, []byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("set addr1/k1: %v", err)
	}
	if err := sdb.SetAccountKV(addr1, kvdomains.SystemDynamicProperty, []byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("set addr1/k2: %v", err)
	}
	if err := sdb.SetAccountKV(addr2, kvdomains.SystemDynamicProperty, []byte("k3"), []byte("v3")); err != nil {
		t.Fatalf("set addr2/k3: %v", err)
	}

	if _, stats, err := sdb.CommitWithStats(); err != nil {
		t.Fatalf("commit: %v", err)
	} else if stats.Accounts != 2 || stats.KVAccounts != 2 || stats.KVItems < 3 {
		t.Fatalf("stats counts = accounts:%d kvAccounts:%d kvItems:%d, want accounts=2 kvAccounts=2 kvItems>=3", stats.Accounts, stats.KVAccounts, stats.KVItems)
	} else if stats.Mutations.KVPutItems != 3 || stats.Mutations.KVDomain(kvdomains.SystemDynamicProperty).Puts != 3 {
		t.Fatalf("mutation stats = %+v domain=%+v, want 3 SystemDynamicProperty puts", stats.Mutations, stats.Mutations.KVDomain(kvdomains.SystemDynamicProperty))
	} else if stats.CommitmentUpdates != 5 {
		t.Fatalf("commitment updates = %d, want 5 unique account/KV latest updates", stats.CommitmentUpdates)
	}
}

func TestCommitScopeReusesSharedDomainTxAcrossCommits(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x24)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)

	scope := sdb.NewCommitScope()
	defer scope.Close()
	sharedTx := scope.tx
	sharedWriter := scope.latestWriter
	sharedCommitmentState := scope.commitmentState

	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	root1, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{})
	if err != nil {
		t.Fatalf("commit1: %v", err)
	}
	if scope.tx != sharedTx || scope.latestWriter != sharedWriter || scope.commitmentState != sharedCommitmentState {
		t.Fatal("commit scope replaced shared domain transaction objects after first commit")
	}
	if scope.commits != 1 {
		t.Fatalf("scope commits after first commit = %d, want 1", scope.commits)
	}
	if len(sharedCommitmentState.touches) != 0 || len(sharedCommitmentState.touchValues) != 0 || sharedCommitmentState.generation != nil || sharedCommitmentState.latestReader != nil {
		t.Fatal("shared commitment state retained first commit's references")
	}
	if mutations := scope.tx.Mutations(); len(mutations) != 0 {
		t.Fatalf("shared tx retained %d mutations after first commit", len(mutations))
	}

	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("set k2: %v", err)
	}
	root2, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{})
	if err != nil {
		t.Fatalf("commit2: %v", err)
	}
	if root2 == root1 {
		t.Fatal("second scoped commit did not move commitment root")
	}
	if scope.tx != sharedTx || scope.latestWriter != sharedWriter || scope.commitmentState != sharedCommitmentState {
		t.Fatal("commit scope replaced shared domain transaction objects after second commit")
	}
	if scope.commits != 2 {
		t.Fatalf("scope commits after second commit = %d, want 2", scope.commits)
	}
	if len(sharedCommitmentState.touches) != 0 || len(sharedCommitmentState.touchValues) != 0 || sharedCommitmentState.generation != nil || sharedCommitmentState.latestReader != nil {
		t.Fatal("shared commitment state retained second commit's references")
	}
	if mutations := scope.tx.Mutations(); len(mutations) != 0 {
		t.Fatalf("shared tx retained %d mutations after second commit", len(mutations))
	}

	reopened, err := New(root2, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if got, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k1")); err != nil || !ok || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("k1 after scoped commits = %q ok=%v err=%v, want v1", got, ok, err)
	}
	if got, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k2")); err != nil || !ok || !bytes.Equal(got, []byte("v2")) {
		t.Fatalf("k2 after scoped commits = %q ok=%v err=%v, want v2", got, ok, err)
	}
}

func TestCommitScopeUsesPlanSuppliedLatestDomainFlush(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x25)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	scope := sdb.NewCommitScope()
	defer scope.Close()

	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("set kv: %v", err)
	}
	flushed := false
	root, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error {
			flushed = true
			return scope.FlushLatest()
		},
	})
	if err != nil {
		t.Fatalf("commit with plan supplied flush: %v", err)
	}
	if !flushed {
		t.Fatal("plan supplied flush was not called")
	}
	if got, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || !bytes.Equal(got, []byte("v")) {
		t.Fatalf("latest after plan supplied flush = %q ok=%v err=%v, want v", got, ok, err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(sdb.db.DiskDB())
	if err != nil {
		t.Fatalf("rebuild latest commitment: %v", err)
	}
	if rebuilt != root {
		t.Fatalf("plan-flush root = %x, rebuilt latest-domain root = %x", root, rebuilt)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if got, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || !bytes.Equal(got, []byte("v")) {
		t.Fatalf("reopened kv after plan supplied flush = %q ok=%v err=%v, want v", got, ok, err)
	}
}

func TestCommitScopeComputesRootFromUnflushedLatestBatch(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x27)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	scope := sdb.NewCommitScope()
	defer scope.Close()

	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("set kv: %v", err)
	}
	flushHookCalled := false
	root, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error {
			flushHookCalled = true
			return nil
		},
	})
	if err != nil {
		t.Fatalf("commit with deferred latest flush: %v", err)
	}
	if !flushHookCalled {
		t.Fatal("latest-domain flush hook was not called")
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || ok {
		t.Fatalf("disk latest before explicit scoped flush ok=%v err=%v, want not visible", ok, err)
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("explicit scoped latest flush: %v", err)
	}
	if got, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || !bytes.Equal(got, []byte("v")) {
		t.Fatalf("disk latest after explicit scoped flush = %q ok=%v err=%v, want v", got, ok, err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(sdb.db.DiskDB())
	if err != nil {
		t.Fatalf("rebuild latest commitment: %v", err)
	}
	if rebuilt != root {
		t.Fatalf("deferred-flush root = %x, rebuilt latest-domain root = %x", root, rebuilt)
	}
}

func TestCommitScopeComputesDeleteRootFromUnflushedLatestBatch(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x28)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v1")); err != nil {
		t.Fatalf("set initial kv: %v", err)
	}
	initialRoot, err := sdb.Commit()
	if err != nil {
		t.Fatalf("initial commit: %v", err)
	}

	scope := sdb.NewCommitScope()
	defer scope.Close()
	if err := sdb.DeleteAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil {
		t.Fatalf("delete kv: %v", err)
	}
	flushHookCalled := false
	root, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error {
			flushHookCalled = true
			return nil
		},
	})
	if err != nil {
		t.Fatalf("commit with deferred latest delete: %v", err)
	}
	if !flushHookCalled {
		t.Fatal("latest-domain flush hook was not called")
	}
	if root == initialRoot {
		t.Fatal("deferred latest delete did not move commitment root")
	}
	if got, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("disk latest before explicit delete flush = %q ok=%v err=%v, want v1", got, ok, err)
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("explicit scoped latest delete flush: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || ok {
		t.Fatalf("disk latest after explicit delete flush ok=%v err=%v, want missing", ok, err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(sdb.db.DiskDB())
	if err != nil {
		t.Fatalf("rebuild latest commitment: %v", err)
	}
	if rebuilt != root {
		t.Fatalf("deferred-delete root = %x, rebuilt latest-domain root = %x", root, rebuilt)
	}
}

func TestCommitScopeComputesAccountRootFromUnflushedLatestBatch(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x2d)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 123)
	scope := sdb.NewCommitScope()
	defer scope.Close()

	root, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error { return nil },
	})
	if err != nil {
		t.Fatalf("commit with deferred account latest flush: %v", err)
	}
	if _, ok, err := rawdb.ReadStateAccountLatest(sdb.db.DiskDB(), addr); err != nil || ok {
		t.Fatalf("disk account latest before explicit scoped flush ok=%v err=%v, want not visible", ok, err)
	}
	sdb.stateObjects = make(map[tcommon.Address]*stateObject)
	if got := sdb.GetBalance(addr); got != 123 {
		t.Fatalf("balance through pending account latest = %d, want 123", got)
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("explicit scoped latest flush: %v", err)
	}
	if _, ok, err := rawdb.ReadStateAccountLatest(sdb.db.DiskDB(), addr); err != nil || !ok {
		t.Fatalf("disk account latest after explicit scoped flush ok=%v err=%v, want visible", ok, err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(sdb.db.DiskDB())
	if err != nil {
		t.Fatalf("rebuild latest commitment: %v", err)
	}
	if rebuilt != root {
		t.Fatalf("deferred-account root = %x, rebuilt latest-domain root = %x", root, rebuilt)
	}
}

func TestCommitScopeComputesGenerationRootFromUnflushedLatestBatch(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x2e)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("old"), []byte("v1")); err != nil {
		t.Fatalf("set initial kv: %v", err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("initial commit: %v", err)
	}
	scope := sdb.NewCommitScope()
	defer scope.Close()
	if err := sdb.ResetAccountKV(addr); err != nil {
		t.Fatalf("reset account kv: %v", err)
	}
	root, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error { return nil },
	})
	if err != nil {
		t.Fatalf("commit with deferred generation flush: %v", err)
	}
	if generation, ok, err := rawdb.ReadStateKVGeneration(sdb.db.DiskDB(), addr); err != nil || ok {
		t.Fatalf("disk generation before explicit scoped flush = %d ok=%v err=%v, want not visible", generation, ok, err)
	}
	if generation, ok, err := scope.latestReader.KVGeneration(addr); err != nil || !ok || generation != 1 {
		t.Fatalf("pending generation = %d ok=%v err=%v, want 1", generation, ok, err)
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("explicit scoped latest flush: %v", err)
	}
	if generation, ok, err := rawdb.ReadStateKVGeneration(sdb.db.DiskDB(), addr); err != nil || !ok || generation != 1 {
		t.Fatalf("disk generation after explicit scoped flush = %d ok=%v err=%v, want 1", generation, ok, err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(sdb.db.DiskDB())
	if err != nil {
		t.Fatalf("rebuild latest commitment: %v", err)
	}
	if rebuilt != root {
		t.Fatalf("deferred-generation root = %x, rebuilt latest-domain root = %x", root, rebuilt)
	}
}

func TestCommitScopeLatestReaderSeesUnflushedBatchWrites(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x26)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	scope := sdb.NewCommitScope()
	defer scope.Close()

	generation := func(tcommon.Address) (uint64, error) { return 0, nil }
	commitment := NewDomainCommitmentStateWithGenerationResolver(sdb, generation)
	if err := scope.prepare(generation, commitment, 1); err != nil {
		t.Fatalf("prepare scope: %v", err)
	}
	if err := scope.tx.DomainPut(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v1")); err != nil {
		t.Fatalf("domain put: %v", err)
	}
	if err := scope.tx.Flush(context.Background()); err != nil {
		t.Fatalf("flush shared tx: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || ok {
		t.Fatalf("disk latest before scoped batch flush ok=%v err=%v, want not visible", ok, err)
	}
	if got, ok, err := scope.tx.GetLatest(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("scope latest before batch flush = %q ok=%v err=%v, want v1", got, ok, err)
	}
	if err := scope.tx.DomainDel(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil {
		t.Fatalf("domain delete: %v", err)
	}
	if err := scope.tx.Flush(context.Background()); err != nil {
		t.Fatalf("flush delete: %v", err)
	}
	if got, ok, err := scope.tx.GetLatest(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || ok {
		t.Fatalf("scope latest after pending delete = %q ok=%v err=%v, want missing", got, ok, err)
	}
}

func TestAccountKVLatestBatchDomainDelPrefixSeesPendingWrites(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x29)
	writer := newAccountKVLatestDomainBatch(sdb.db.DiskDB(), func(tcommon.Address) (uint64, error) {
		return 0, nil
	}, nil, nil)

	if err := writer.DomainPut(addr, kvdomains.SystemDynamicProperty, []byte("prefix/1"), []byte("one")); err != nil {
		t.Fatalf("domain put: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest before prefix delete ok=%v err=%v, want not visible", ok, err)
	}
	if err := writer.DomainDelPrefix(addr, kvdomains.SystemDynamicProperty, []byte("prefix/")); err != nil {
		t.Fatalf("domain prefix delete: %v", err)
	}
	if _, ok, err := writer.readLatest(addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("pending latest after prefix delete ok=%v err=%v, want missing", ok, err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest before explicit flush ok=%v err=%v, want still not visible", ok, err)
	}
	if err := writer.flush(); err != nil {
		t.Fatalf("flush writer: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest after prefix delete flush ok=%v err=%v, want missing", ok, err)
	}
}

func TestCommitScopePrefixDeleteRecordsPendingLatestTouches(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x2a)
	scope := sdb.NewCommitScope()
	defer scope.Close()
	generation := func(tcommon.Address) (uint64, error) { return 0, nil }

	commitment1 := NewDomainCommitmentStateWithGenerationResolver(sdb, generation)
	if err := scope.prepare(generation, commitment1, 1); err != nil {
		t.Fatalf("prepare first scope commit: %v", err)
	}
	if err := scope.tx.DomainPut(addr, kvdomains.SystemDynamicProperty, []byte("prefix/1"), []byte("one")); err != nil {
		t.Fatalf("domain put: %v", err)
	}
	if err := scope.tx.Flush(context.Background()); err != nil {
		t.Fatalf("flush first domain tx: %v", err)
	}
	root1, err := commitment1.ComputeCommitment(context.Background(), 1, 1)
	if err != nil {
		t.Fatalf("compute first commitment: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest after first unflushed put ok=%v err=%v, want not visible", ok, err)
	}

	commitment2 := NewDomainCommitmentStateWithGenerationResolver(sdb, generation)
	if err := scope.prepare(generation, commitment2, 2); err != nil {
		t.Fatalf("prepare second scope commit: %v", err)
	}
	if err := scope.tx.DomainDelPrefix(addr, kvdomains.SystemDynamicProperty, []byte("prefix/")); err != nil {
		t.Fatalf("domain prefix delete: %v", err)
	}
	if err := scope.tx.Flush(context.Background()); err != nil {
		t.Fatalf("flush second domain tx: %v", err)
	}
	root2, err := commitment2.ComputeCommitment(context.Background(), 2, 2)
	if err != nil {
		t.Fatalf("compute second commitment: %v", err)
	}
	if root2 == root1 {
		t.Fatal("pending prefix delete did not move commitment root")
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest before explicit prefix-delete flush ok=%v err=%v, want not visible", ok, err)
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("explicit scoped latest flush: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest after explicit prefix-delete flush ok=%v err=%v, want missing", ok, err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(sdb.db.DiskDB())
	if err != nil {
		t.Fatalf("rebuild latest commitment: %v", err)
	}
	if rebuilt != root2 {
		t.Fatalf("pending-prefix-delete root = %x, rebuilt latest-domain root = %x", root2, rebuilt)
	}
}

func TestCommitScopeStateDBReadsUnflushedLatestAcrossCommits(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x2b)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	scope := sdb.NewCommitScope()
	defer scope.Close()

	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v1")); err != nil {
		t.Fatalf("set kv: %v", err)
	}
	if _, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error { return nil },
	}); err != nil {
		t.Fatalf("commit with deferred latest flush: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || ok {
		t.Fatalf("disk latest before range flush ok=%v err=%v, want not visible", ok, err)
	}
	if got, ok, err := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("StateDB GetAccountKV through pending latest = %q ok=%v err=%v, want v1", got, ok, err)
	}
	copied, err := sdb.Copy()
	if err != nil {
		t.Fatalf("copy StateDB with pending latest: %v", err)
	}
	if got, ok, err := copied.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("copied StateDB GetAccountKV through pending latest = %q ok=%v err=%v, want v1", got, ok, err)
	}
	batch, err := sdb.GetAccountKVBatch(addr, kvdomains.SystemDynamicProperty, [][]byte{[]byte("k")})
	if err != nil {
		t.Fatalf("StateDB GetAccountKVBatch through pending latest: %v", err)
	}
	if got := batch[string([]byte("k"))]; !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("StateDB batch pending latest = %q, want v1", got)
	}
	var iterated [][]byte
	if err := sdb.IterateAccountKV(addr, kvdomains.SystemDynamicProperty, []byte(""), func(key, value []byte) (bool, error) {
		iterated = append(iterated, append(append([]byte(nil), key...), value...))
		return true, nil
	}); err != nil {
		t.Fatalf("StateDB IterateAccountKV through pending latest: %v", err)
	}
	if len(iterated) != 1 || !bytes.Equal(iterated[0], []byte("kv1")) {
		t.Fatalf("StateDB iterator pending latest = %q, want key/value kv1", iterated)
	}
}

func TestCommitScopeStateDBPrefixDeleteSeesUnflushedPriorCommit(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x2c)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	scope := sdb.NewCommitScope()
	defer scope.Close()

	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("prefix/1"), []byte("one")); err != nil {
		t.Fatalf("set kv: %v", err)
	}
	root1, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error { return nil },
	})
	if err != nil {
		t.Fatalf("commit with deferred latest flush: %v", err)
	}
	if err := sdb.DeleteAccountKVPrefix(addr, kvdomains.SystemDynamicProperty, []byte("prefix/")); err != nil {
		t.Fatalf("StateDB prefix delete through pending latest: %v", err)
	}
	root2, _, err := sdb.CommitWithStatsOptionsInScope(scope, CommitOptions{
		FlushLatestDomain: func() error { return nil },
	})
	if err != nil {
		t.Fatalf("commit pending prefix delete: %v", err)
	}
	if root2 == root1 {
		t.Fatal("StateDB prefix delete over pending latest did not move commitment root")
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest before explicit range flush ok=%v err=%v, want not visible", ok, err)
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("explicit scoped latest flush: %v", err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDynamicProperty, []byte("prefix/1")); err != nil || ok {
		t.Fatalf("disk latest after explicit range flush ok=%v err=%v, want missing", ok, err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(sdb.db.DiskDB())
	if err != nil {
		t.Fatalf("rebuild latest commitment: %v", err)
	}
	if rebuilt != root2 {
		t.Fatalf("StateDB pending-prefix root = %x, rebuilt latest-domain root = %x", root2, rebuilt)
	}
}

func TestAccountKVNoopLatestWritesDoNotDirtyState(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x13)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("set: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	reopened.SetAccountKVIndexStore(reopened.db.DiskDB())
	if err := reopened.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("set same: %v", err)
	}
	obj := reopened.getStateObject(addr)
	if obj == nil {
		t.Fatal("account missing")
	}
	if len(obj.kvDirty) != 0 || obj.dirty {
		t.Fatalf("same-value write dirtied state: dirty=%t kvDirty=%d", obj.dirty, len(obj.kvDirty))
	}
	root2, err := reopened.Commit()
	if err != nil {
		t.Fatalf("commit noop: %v", err)
	}
	if root2 != root {
		t.Fatalf("noop commit moved root: got %x want %x", root2, root)
	}
}

func TestAccountKVNetZeroDirtyWriteSkipsCommitWork(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x14)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("set: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	index := &countingKVIndexStore{KeyValueStore: reopened.db.DiskDB()}
	reopened.SetAccountKVIndexStore(index)
	if err := reopened.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("temp")); err != nil {
		t.Fatalf("set temp: %v", err)
	}
	if err := reopened.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("set original: %v", err)
	}

	index.resetCounts()
	root2, err := reopened.Commit()
	if err != nil {
		t.Fatalf("commit net-zero: %v", err)
	}
	if root2 != root {
		t.Fatalf("net-zero write moved root: got %x want %x", root2, root)
	}
	if index.puts != 0 || index.deletes != 0 {
		t.Fatalf("net-zero write touched latest index: puts=%d deletes=%d", index.puts, index.deletes)
	}
	obj := reopened.getStateObject(addr)
	if obj == nil {
		t.Fatal("account missing after net-zero write")
	}
	if obj.dirty || len(obj.kvDirty) != 0 {
		t.Fatalf("net-zero write left dirty state: dirty=%v kvDirty=%d", obj.dirty, len(obj.kvDirty))
	}
}

func TestAccountKVNetZeroWriteSkipsDomainChangeSet(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x15)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemReward, []byte("cycle"), []byte("orig")); err != nil {
		t.Fatalf("set: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	reopened.SetAccountKVIndexStore(reopened.db.DiskDB())
	if err := reopened.SetAccountKV(addr, kvdomains.SystemReward, []byte("cycle"), []byte("next")); err != nil {
		t.Fatalf("set next: %v", err)
	}
	if err := reopened.SetAccountKV(addr, kvdomains.SystemReward, []byte("cycle"), []byte("orig")); err != nil {
		t.Fatalf("restore original: %v", err)
	}
	var blockHash tcommon.Hash
	blockHash[0] = 0x15
	reopened.SetDomainChangeSetWriter(reopened.db.DiskDB(), 15, blockHash)
	root2, err := reopened.Commit()
	if err != nil {
		t.Fatalf("commit net-zero: %v", err)
	}
	if root2 != root {
		t.Fatalf("net-zero write moved root: got %x want %x", root2, root)
	}
	var changes int
	if err := rawdb.IterateStateDomainChanges(reopened.db.DiskDB(), 15, func(*rawdb.StateDomainChange) (bool, error) {
		changes++
		return true, nil
	}); err != nil {
		t.Fatalf("iterate changes: %v", err)
	}
	if changes != 0 {
		t.Fatalf("net-zero write recorded %d domain changes", changes)
	}
}

func TestReadCachedStorageDoesNotCommitAsDirty(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x16)
	var slot, value tcommon.Hash
	slot[31] = 0x01
	value[31] = 0x7b
	sdb.SetState(addr, slot, value)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit storage: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	index := &countingKVIndexStore{KeyValueStore: reopened.db.DiskDB()}
	reopened.SetAccountKVIndexStore(index)
	if got := reopened.GetState(addr, slot); got != value {
		t.Fatalf("cached storage read = %x, want %x", got, value)
	}
	reopened.AddBalance(addr, 1)

	index.resetCounts()
	if _, err := reopened.Commit(); err != nil {
		t.Fatalf("commit balance-only after storage read: %v", err)
	}
	if index.puts != 0 || index.deletes != 0 {
		t.Fatalf("read-only storage cache touched latest index: puts=%d deletes=%d", index.puts, index.deletes)
	}
}

func TestSetStateSameValueDoesNotDirtyStorage(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x17)
	var slot, value tcommon.Hash
	slot[31] = 0x02
	value[31] = 0x2a
	sdb.SetState(addr, slot, value)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit storage: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	reopened.SetAccountKVIndexStore(reopened.db.DiskDB())
	reopened.SetState(addr, slot, value)
	obj := reopened.getStateObject(addr)
	if obj == nil {
		t.Fatal("account missing")
	}
	if _, dirty := obj.dirtyStorage[slot]; dirty || obj.dirty {
		t.Fatalf("same-value SetState dirtied account: accountDirty=%t storageDirty=%t", obj.dirty, dirty)
	}
}

func TestStorageCommitReusesSetStatePreimage(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x19)
	var slot, original, next tcommon.Hash
	slot[31] = 0x04
	original[31] = 0x31
	next[31] = 0x32
	sdb.SetState(addr, slot, original)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit original storage: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	index := &countingKVIndexStore{KeyValueStore: reopened.db.DiskDB()}
	reopened.SetAccountKVIndexStore(index)
	index.resetCounts()
	reopened.SetState(addr, slot, next)
	if got := index.getsByDomain[kvdomains.ContractStorage]; got != 1 {
		t.Fatalf("SetState contract-storage reads = %d, want 1", got)
	}

	index.resetCounts()
	root2, err := reopened.Commit()
	if err != nil {
		t.Fatalf("commit updated storage: %v", err)
	}
	if got := index.getsByDomain[kvdomains.ContractStorage]; got != 0 {
		t.Fatalf("commit repeated contract-storage reads = %d, want 0", got)
	}

	check, err := New(root2, sdb.db)
	if err != nil {
		t.Fatalf("reopen updated root: %v", err)
	}
	check.SetAccountKVIndexStore(check.db.DiskDB())
	if got := check.GetState(addr, slot); got != next {
		t.Fatalf("updated storage = %x, want %x", got, next)
	}
}

func TestStorageCommitLazilyRecreatesDirtyOrigins(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x1b)
	var slot, original, next tcommon.Hash
	slot[31] = 0x06
	original[31] = 0x51
	next[31] = 0x52

	sdb.SetState(addr, slot, original)
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("commit original storage: %v", err)
	}
	obj := sdb.getStateObject(addr)
	if obj == nil {
		t.Fatal("account missing after first commit")
	}
	if obj.dirtyStorage != nil {
		t.Fatalf("dirty origins retained after commit: %d", len(obj.dirtyStorage))
	}

	// A second write on the same cached state object must lazily recreate the
	// origin map and preserve the committed value as its pre-image.
	sdb.SetState(addr, slot, next)
	origin, ok := obj.dirtyStorage[slot]
	if !ok || !origin.loaded || !origin.exists || origin.value != original {
		t.Fatalf("second-write origin = %+v, want loaded existing %x", origin, original)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit updated storage: %v", err)
	}
	if obj.dirtyStorage != nil {
		t.Fatalf("dirty origins retained after second commit: %d", len(obj.dirtyStorage))
	}

	check, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen updated root: %v", err)
	}
	check.SetAccountKVIndexStore(check.db.DiskDB())
	if got := check.GetState(addr, slot); got != next {
		t.Fatalf("updated storage = %x, want %x", got, next)
	}
}

func TestStoragePreimageSurvivesSnapshotAndStateCopy(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x1a)
	var slot, original, first, reverted tcommon.Hash
	slot[31] = 0x05
	original[31] = 0x41
	first[31] = 0x42
	reverted[31] = 0x43
	sdb.SetState(addr, slot, original)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit original storage: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	index := &countingKVIndexStore{KeyValueStore: reopened.db.DiskDB()}
	reopened.SetAccountKVIndexStore(index)

	// Reverting the first write must discard its captured origin. The next
	// first write then captures the same durable pre-image afresh.
	snap := reopened.Snapshot()
	reopened.SetState(addr, slot, reverted)
	reopened.RevertToSnapshot(snap)
	obj := reopened.getStateObject(addr)
	if _, dirty := obj.dirtyStorage[slot]; dirty {
		t.Fatal("first-write revert retained dirty storage origin")
	}

	reopened.SetState(addr, slot, first)
	origin, ok := obj.dirtyStorage[slot]
	if !ok || !origin.loaded || !origin.exists || origin.value != original {
		t.Fatalf("captured origin = %+v, want loaded existing %x", origin, original)
	}

	// A nested write/revert must keep the interval's original pre-image, and a
	// StateDB copy handed to async commit must retain it as well.
	nested := reopened.Snapshot()
	reopened.SetState(addr, slot, reverted)
	reopened.RevertToSnapshot(nested)
	if got := obj.dirtyStorage[slot]; got != origin {
		t.Fatalf("nested revert origin = %+v, want %+v", got, origin)
	}
	copyState, err := reopened.Copy()
	if err != nil {
		t.Fatalf("copy state: %v", err)
	}
	copyObj := copyState.getStateObject(addr)
	if got := copyObj.dirtyStorage[slot]; got != origin {
		t.Fatalf("copied origin = %+v, want %+v", got, origin)
	}

	index.resetCounts()
	root2, err := copyState.Commit()
	if err != nil {
		t.Fatalf("commit copied state: %v", err)
	}
	if got := index.getsByDomain[kvdomains.ContractStorage]; got != 0 {
		t.Fatalf("copied commit repeated contract-storage reads = %d, want 0", got)
	}
	check, err := New(root2, sdb.db)
	if err != nil {
		t.Fatalf("reopen copied root: %v", err)
	}
	check.SetAccountKVIndexStore(check.db.DiskDB())
	if got := check.GetState(addr, slot); got != first {
		t.Fatalf("copied storage = %x, want %x", got, first)
	}
}

func TestStorageNetZeroWriteSkipsAccountKVCommit(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x18)
	var slot, original, next tcommon.Hash
	slot[31] = 0x03
	original[31] = 0x11
	next[31] = 0x22
	sdb.SetState(addr, slot, original)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit storage: %v", err)
	}

	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	index := &countingKVIndexStore{KeyValueStore: reopened.db.DiskDB()}
	reopened.SetAccountKVIndexStore(index)
	reopened.SetState(addr, slot, next)
	reopened.SetState(addr, slot, original)

	index.resetCounts()
	root2, err := reopened.Commit()
	if err != nil {
		t.Fatalf("commit net-zero storage: %v", err)
	}
	if root2 != root {
		t.Fatalf("net-zero storage moved root: got %x want %x", root2, root)
	}
	if index.puts != 0 || index.deletes != 0 {
		t.Fatalf("net-zero storage touched latest index: puts=%d deletes=%d", index.puts, index.deletes)
	}
	if got := index.getsByDomain[kvdomains.ContractStorage]; got != 0 {
		t.Fatalf("net-zero commit repeated contract-storage reads = %d, want 0", got)
	}
	obj := reopened.getStateObject(addr)
	if obj == nil {
		t.Fatal("account missing after net-zero storage")
	}
	if obj.dirty || len(obj.kvDirty) != 0 || len(obj.dirtyStorage) != 0 {
		t.Fatalf("net-zero storage left dirty state: dirty=%v kvDirty=%d dirtyStorage=%d", obj.dirty, len(obj.kvDirty), len(obj.dirtyStorage))
	}
}

func TestLoadAccountReferencePreservesAccountKVRoot(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x12)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.WitnessCapsule, []byte("witness"), []byte("rooted")); err != nil {
		t.Fatalf("set kv: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}

	source, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	acc := source.AccountReference(addr)
	if acc == nil {
		t.Fatal("account reference missing")
	}
	reloaded, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	reloaded.LoadAccountReference(acc)
	got, ok, err := reloaded.GetAccountKV(addr, kvdomains.WitnessCapsule, []byte("witness"))
	if err != nil || !ok || string(got) != "rooted" {
		t.Fatalf("loaded account lost KV root: got %q ok=%v err=%v", got, ok, err)
	}
}

func TestLoadAccountSnapshotReferencePreservesEnvelope(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x13)
	acc := sdb.CreateAccount(addr, corepb.AccountType_Normal)
	acc.SetAllowance(7)
	if err := sdb.SetAccountKV(addr, kvdomains.WitnessCapsule, []byte("witness"), []byte("snapshot")); err != nil {
		t.Fatalf("set kv: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}

	source, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := source.AccountSnapshotReference(addr)
	if snapshot == nil || snapshot.Account == nil {
		t.Fatal("account snapshot missing")
	}
	reloaded, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	reloaded.LoadAccountSnapshotReference(snapshot)
	if got := reloaded.GetAllowance(addr); got != 7 {
		t.Fatalf("snapshot account allowance = %d, want 7", got)
	}
	got, ok, err := reloaded.GetAccountKV(addr, kvdomains.WitnessCapsule, []byte("witness"))
	if err != nil || !ok || string(got) != "snapshot" {
		t.Fatalf("loaded snapshot lost KV root: got %q ok=%v err=%v", got, ok, err)
	}
}

func TestAccountSnapshotReferenceIntoReusesEnvelope(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x14)
	acc := sdb.CreateAccount(addr, corepb.AccountType_Normal)
	acc.SetAllowance(7)

	snapshot := sdb.AccountSnapshotReference(addr)
	if snapshot == nil {
		t.Fatal("initial account snapshot missing")
	}
	obj := sdb.getStateObject(addr)
	obj.accountProto = []byte("refreshed")
	obj.accountKVRoot = tcommon.BytesToHash([]byte{0x22})
	obj.accountKVGeneration = 9
	obj.codeHash = tcommon.BytesToHash([]byte{0x33})
	acc.SetAllowance(11)

	reused := sdb.AccountSnapshotReferenceInto(addr, snapshot)
	if reused != snapshot {
		t.Fatal("account snapshot envelope was replaced instead of refreshed")
	}
	if reused.Account != acc || reused.Account.Allowance() != 11 {
		t.Fatalf("refreshed account = %+v, want original pointer with allowance 11", reused.Account)
	}
	if string(reused.AccountProto) != "refreshed" || reused.AccountKVRoot != obj.accountKVRoot || reused.AccountKVGeneration != 9 || reused.CodeHash != obj.codeHash {
		t.Fatalf("refreshed envelope = %+v, want current state object metadata", reused)
	}
	if got := sdb.AccountSnapshotReferenceInto(testAddr(0x15), snapshot); got != nil {
		t.Fatalf("missing account returned stale snapshot: %+v", got)
	}
}

var accountSnapshotBenchmarkSink *AccountSnapshot

func BenchmarkAccountSnapshotReference(b *testing.B) {
	sdb := newTestStateDB(b)
	addr := testAddr(0x14)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)

	b.Run("Fresh", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			accountSnapshotBenchmarkSink = sdb.AccountSnapshotReference(addr)
		}
	})
	b.Run("Reuse", func(b *testing.B) {
		snapshot := sdb.AccountSnapshotReference(addr)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			snapshot = sdb.AccountSnapshotReferenceInto(addr, snapshot)
		}
		accountSnapshotBenchmarkSink = snapshot
	})
}

func TestAccountKVDeterministicRoot(t *testing.T) {
	build := func() tcommon.Hash {
		sdb := newTestStateDB(t)
		addr := testAddr(0x22)
		sdb.CreateAccount(addr, corepb.AccountType_Normal)
		_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("a"), []byte("1"))
		_ = sdb.SetAccountKV(addr, kvdomains.ContractStorage, []byte("b"), []byte("2"))
		_ = sdb.SetAccountKV(addr, kvdomains.SystemProposal, []byte("c"), []byte("3"))
		r, err := sdb.Commit()
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
		return r
	}
	if build() != build() {
		t.Fatal("KV commit is non-deterministic")
	}
}

func TestAccountKVCommitMultipleAccountsWorkerPath(t *testing.T) {
	build := func() (tcommon.Hash, *Database) {
		sdb := newTestStateDB(t)
		for i := 0; i < 16; i++ {
			addr := testAddr(byte(0x80 + i))
			sdb.CreateAccount(addr, corepb.AccountType_Normal)
			if err := sdb.SetAccountKV(addr, kvdomains.SystemDelegation, []byte("k"), []byte{byte(i)}); err != nil {
				t.Fatalf("set account %d: %v", i, err)
			}
		}
		root, err := sdb.Commit()
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
		return root, sdb.db
	}

	rootA, _ := build()
	rootB, db := build()
	if rootA != rootB {
		t.Fatalf("multi-account worker commit root mismatch: %x != %x", rootA, rootB)
	}
	reopened, err := New(rootB, db)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		addr := testAddr(byte(0x80 + i))
		got, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemDelegation, []byte("k"))
		if err != nil || !ok || !bytes.Equal(got, []byte{byte(i)}) {
			t.Fatalf("account %d kv = %x ok=%v err=%v", i, got, ok, err)
		}
	}
}

func TestAccountKVEmptyValueDistinctFromDeleted(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x33)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("empty"), []byte{})
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	reopened, _ := New(root, sdb.db)
	v, ok, _ := reopened.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("empty"))
	if !ok || len(v) != 0 {
		t.Fatalf("empty-but-present value lost: v=%q ok=%v", v, ok)
	}
}

func TestBalanceOnlyAccountKeepsEmptyKVRoot(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x44)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 5)
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	obj := sdb.getStateObject(addr)
	if obj.accountKVRoot != EmptyKVRoot {
		t.Fatalf("balance-only account got non-empty KV root %x", obj.accountKVRoot)
	}
}

func TestResetAccountKVBumpsGenerationAndEmptiesRoot(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x55)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("v"))
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := sdb.ResetAccountKV(addr); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("commit2: %v", err)
	}
	obj := sdb.getStateObject(addr)
	if obj.accountKVRoot != EmptyKVRoot {
		t.Fatalf("KV root after reset = %x, want EmptyKVRoot", obj.accountKVRoot)
	}
	if obj.accountKVGeneration != 1 {
		t.Fatalf("generation after reset = %d, want 1", obj.accountKVGeneration)
	}
	if _, ok, _ := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); ok {
		t.Fatal("key should be unreachable after reset+commit")
	}
}

func TestResetAccountKVRevertRestoresOverlay(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x66)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("orig"))
	snap := sdb.Snapshot()
	_ = sdb.ResetAccountKV(addr)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k2"), []byte("new"))
	sdb.RevertToSnapshot(snap)
	if g, ok, _ := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); !ok || string(g) != "orig" {
		t.Fatalf("k after revert-past-reset = %q,%v, want orig,true", g, ok)
	}
	if obj := sdb.getStateObject(addr); obj.accountKVGeneration != 0 {
		t.Fatalf("generation after revert = %d, want 0", obj.accountKVGeneration)
	}
}

func TestAccountKVTrieCacheInvalidatedAcrossResetRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x65)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k"), []byte("orig"))
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	sdb, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || string(got) != "orig" {
		t.Fatalf("warm cache get = %q ok=%v err=%v", got, ok, err)
	}
	snap := sdb.Snapshot()
	if err := sdb.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || ok {
		t.Fatalf("reset key visible through stale trie cache: ok=%v err=%v", ok, err)
	}
	sdb.RevertToSnapshot(snap)
	if got, ok, err := sdb.GetAccountKV(addr, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || !ok || string(got) != "orig" {
		t.Fatalf("reverted get = %q ok=%v err=%v, want orig,true,nil", got, ok, err)
	}
}

func TestAccountKVLatestIndexCommitDeleteAndIterate(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x67)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDelegation, []byte("aa/2"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDelegation, []byte("aa/1"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	got, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDelegation, []byte("aa/1"))
	if err != nil || !ok || string(got) != "1" {
		t.Fatalf("latest index = %q ok=%v err=%v, want 1,true,nil", got, ok, err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	err = reopened.IterateAccountKV(addr, kvdomains.SystemDelegation, []byte("aa/"), func(key, value []byte) (bool, error) {
		keys = append(keys, string(key)+"="+string(value))
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"aa/1=1", "aa/2=2"}; !equalStringSlices(keys, want) {
		t.Fatalf("iteration = %v, want %v", keys, want)
	}

	if err := reopened.DeleteAccountKV(addr, kvdomains.SystemDelegation, []byte("aa/1")); err != nil {
		t.Fatal(err)
	}
	root, err = reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDelegation, []byte("aa/1")); err != nil || ok {
		t.Fatalf("deleted latest index ok=%v err=%v", ok, err)
	}
	reopened, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemDelegation, []byte("aa/1")); err != nil || ok {
		t.Fatalf("deleted flat value ok=%v err=%v", ok, err)
	}
}

func TestAccountKVIterateMergesDirtyOverlay(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x68)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemMarket, []byte("p/1"), []byte("old"))
	_ = sdb.SetAccountKV(addr, kvdomains.SystemMarket, []byte("p/2"), []byte("keep"))
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	_ = reopened.SetAccountKV(addr, kvdomains.SystemMarket, []byte("p/1"), []byte("new"))
	_ = reopened.SetAccountKV(addr, kvdomains.SystemMarket, []byte("p/3"), []byte("overlay"))
	_ = reopened.DeleteAccountKV(addr, kvdomains.SystemMarket, []byte("p/2"))

	var keys []string
	err = reopened.IterateAccountKV(addr, kvdomains.SystemMarket, []byte("p/"), func(key, value []byte) (bool, error) {
		keys = append(keys, string(key)+"="+string(value))
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"p/1=new", "p/3=overlay"}; !equalStringSlices(keys, want) {
		t.Fatalf("merged iteration = %v, want %v", keys, want)
	}
}

func TestDeleteAccountKVPrefixUsesLatestIndex(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x69)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.SystemReward, []byte("cycle/1"), []byte("1"))
	_ = sdb.SetAccountKV(addr, kvdomains.SystemReward, []byte("cycle/2"), []byte("2"))
	_ = sdb.SetAccountKV(addr, kvdomains.SystemReward, []byte("other"), []byte("x"))
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.DeleteAccountKVPrefix(addr, kvdomains.SystemReward, []byte("cycle/")); err != nil {
		t.Fatal(err)
	}
	root, err = reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range [][]byte{[]byte("cycle/1"), []byte("cycle/2")} {
		if _, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemReward, key); err != nil || ok {
			t.Fatalf("%s survived prefix delete: ok=%v err=%v", key, ok, err)
		}
		if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemReward, key); err != nil || ok {
			t.Fatalf("%s survived latest prefix delete: ok=%v err=%v", key, ok, err)
		}
	}
	if got, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemReward, []byte("other")); err != nil || !ok || string(got) != "x" {
		t.Fatalf("other = %q ok=%v err=%v", got, ok, err)
	}
}

func TestDeleteAccountKVPrefixCreatedUsesDirtyOverlayAndReverts(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x6f)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	for key, value := range map[string]string{
		"prefix/1": "one",
		"prefix/2": "two",
		"other":    "keep",
	} {
		if err := sdb.SetAccountKV(addr, kvdomains.SystemReward, []byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := sdb.Snapshot()
	if err := sdb.DeleteAccountKVPrefix(addr, kvdomains.SystemReward, []byte("prefix/")); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"prefix/1", "prefix/2"} {
		if value, exists, err := sdb.GetAccountKV(addr, kvdomains.SystemReward, []byte(key)); err != nil || exists {
			t.Fatalf("deleted %s = %q exists=%v err=%v", key, value, exists, err)
		}
	}
	if value, exists, err := sdb.GetAccountKV(addr, kvdomains.SystemReward, []byte("other")); err != nil || !exists || string(value) != "keep" {
		t.Fatalf("unmatched row = %q exists=%v err=%v", value, exists, err)
	}

	sdb.RevertToSnapshot(snapshot)
	for key, want := range map[string]string{"prefix/1": "one", "prefix/2": "two", "other": "keep"} {
		value, exists, err := sdb.GetAccountKV(addr, kvdomains.SystemReward, []byte(key))
		if err != nil || !exists || string(value) != want {
			t.Fatalf("reverted %s = %q exists=%v err=%v, want %q", key, value, exists, err, want)
		}
	}
}

func TestResetAccountKVLeavesOldLatestGenerationUnreachable(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x6a)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.ContractStorage, []byte("slot"), []byte("old"))
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	_ = reopened.SetAccountKV(addr, kvdomains.ContractStorage, []byte("slot"), []byte("new"))
	root, err = reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}

	if old, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.ContractStorage, []byte("slot")); err != nil || !ok || string(old) != "old" {
		t.Fatalf("old generation latest = %q ok=%v err=%v", old, ok, err)
	}
	reopened, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	if err := reopened.IterateAccountKV(addr, kvdomains.ContractStorage, []byte("slot"), func(key, value []byte) (bool, error) {
		keys = append(keys, string(key)+"="+string(value))
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"slot=new"}; !equalStringSlices(keys, want) {
		t.Fatalf("generation-scoped iteration = %v, want %v", keys, want)
	}
}

func TestRecreatedAccountUsesNextKVGeneration(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x6b)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	_ = sdb.SetAccountKV(addr, kvdomains.ContractStorage, []byte("slot"), []byte("old"))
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
	_ = reopened.SetAccountKV(addr, kvdomains.ContractStorage, []byte("slot"), []byte("new"))
	root, err = reopened.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err = New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	obj := reopened.getStateObject(addr)
	if obj.accountKVGeneration != 1 {
		t.Fatalf("recreated generation = %d, want 1", obj.accountKVGeneration)
	}
	if got, ok, err := reopened.GetAccountKV(addr, kvdomains.ContractStorage, []byte("slot")); err != nil || !ok || string(got) != "new" {
		t.Fatalf("recreated slot = %q ok=%v err=%v", got, ok, err)
	}
	var keys []string
	if err := reopened.IterateAccountKV(addr, kvdomains.ContractStorage, []byte("slot"), func(key, value []byte) (bool, error) {
		keys = append(keys, string(key)+"="+string(value))
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"slot=new"}; !equalStringSlices(keys, want) {
		t.Fatalf("recreated iteration = %v, want %v", keys, want)
	}
}

func TestAccountKVLatestIndexCanBeBufferedAndDiscarded(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x6c)
	buf := blockbuffer.New(sdb.db.DiskDB())
	var blockHash tcommon.Hash
	blockHash[0] = 0x01
	buf.BeginBlock(blockHash, 1)
	sdb.SetAccountKVIndexStore(buf)

	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDelegation, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.SystemDelegation, []byte("k")); err != nil || ok {
		t.Fatalf("latest index reached disk before buffer flush: ok=%v err=%v", ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVLatest(buf, addr, 0, kvdomains.SystemDelegation, []byte("k")); err != nil || !ok || string(got) != "v" {
		t.Fatalf("buffer latest = %q ok=%v err=%v", got, ok, err)
	}
	buf.CommitBlock()
	buf.DiscardBlock(blockHash)
	if _, ok, err := rawdb.ReadStateKVLatest(buf, addr, 0, kvdomains.SystemDelegation, []byte("k")); err != nil || ok {
		t.Fatalf("discarded latest index visible: ok=%v err=%v", ok, err)
	}
}

func TestAccountKVFlatLatestReadThroughIsAuthoritative(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x6d)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDelegation, []byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	root1, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.SetAccountKV(addr, kvdomains.SystemDelegation, []byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root1, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := reopened.GetAccountKV(addr, kvdomains.SystemDelegation, []byte("k")); err != nil || !ok || string(got) != "v2" {
		t.Fatalf("flat latest read = %q ok=%v err=%v, want v2", got, ok, err)
	}
}

func TestAccountKVFlatCommitWritesCommitmentRoot(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x70)
	key := []byte("cycle")
	if err := sdb.SetAccountKV(addr, kvdomains.SystemReward, key, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	root, stats, err := sdb.CommitWithStats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.KVAccounts != 1 || stats.KVItems != 1 || stats.DeferredKVAccounts != 0 || stats.DeferredKVItems != 0 {
		t.Fatalf("flat stats = kvAccounts:%d kvItems:%d deferred:%d/%d, want 1/1/0/0", stats.KVAccounts, stats.KVItems, stats.DeferredKVAccounts, stats.DeferredKVItems)
	}
	if got, ok, err := rawdb.ReadLatestDomainCommitmentRoot(sdb.db.DiskDB()); err != nil || !ok || got != root {
		t.Fatalf("commitment root = %x ok=%v err=%v, want %x", got, ok, err, root)
	}

	rooted, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rooted.GetAccountKV(addr, kvdomains.SystemReward, key); err != nil || !ok || string(got) != "v1" {
		t.Fatalf("flat read = %q ok=%v err=%v, want v1", got, ok, err)
	}
}

func TestAccountKVFlatCommitStableWhenNoDirtyAccounts(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x71)
	key := []byte("cycle")
	if err := sdb.SetAccountKV(addr, kvdomains.SystemReward, key, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	root1, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	live, err := New(root1, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	live.SetAccountKVIndexStore(sdb.db.DiskDB())
	if err := live.SetAccountKV(addr, kvdomains.SystemReward, key, []byte("v2")); err != nil {
		t.Fatal(err)
	}
	root2, stats, err := live.CommitWithStats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.KVAccounts != 1 || stats.KVItems != 1 || stats.DeferredKVAccounts != 0 || stats.DeferredKVItems != 0 {
		t.Fatalf("flat stats = kvAccounts:%d kvItems:%d deferred:%d/%d, want 1/1/0/0", stats.KVAccounts, stats.KVItems, stats.DeferredKVAccounts, stats.DeferredKVItems)
	}

	checkpoint, err := New(root2, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint.SetAccountKVIndexStore(sdb.db.DiskDB())
	root3, stats, err := checkpoint.CommitWithStats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.RebuiltKVAccounts != 0 || stats.RebuiltKVItems != 0 || stats.Accounts != 0 {
		t.Fatalf("rebuild stats = accounts:%d rebuilt:%d/%d, want 0/0/0", stats.Accounts, stats.RebuiltKVAccounts, stats.RebuiltKVItems)
	}
	if root3 != root2 {
		t.Fatalf("empty flat commit moved root: got %x want %x", root3, root2)
	}
	rooted, err := New(root3, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rooted.GetAccountKV(addr, kvdomains.SystemReward, key); err != nil || !ok || string(got) != "v2" {
		t.Fatalf("rebuilt rooted read = %q ok=%v err=%v, want v2", got, ok, err)
	}
}

func TestAccountKVFinalWriteSkipsSnapshotJournal(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x6e)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	snap := sdb.Snapshot()
	if err := sdb.SetAccountKVFinal(addr, kvdomains.SystemDelegation, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	sdb.RevertToSnapshot(snap)
	if got, ok, err := sdb.GetAccountKV(addr, kvdomains.SystemDelegation, []byte("k")); err != nil || !ok || string(got) != "v" {
		t.Fatalf("final write after snapshot revert = %q ok=%v err=%v, want v", got, ok, err)
	}
}

type ownedMutationWriterSpy struct {
	regularPuts    int
	regularDeletes int
	ownedPuts      int
	encodedPuts    int
	ownedDeletes   int
	putKey         []byte
	putValue       []byte
	encodedValue   []byte
	deleteKey      []byte
}

func (w *ownedMutationWriterSpy) DomainPut(tcommon.Address, kvdomains.KVDomain, []byte, []byte) error {
	w.regularPuts++
	return nil
}

func (w *ownedMutationWriterSpy) DomainDel(tcommon.Address, kvdomains.KVDomain, []byte) error {
	w.regularDeletes++
	return nil
}

func (*ownedMutationWriterSpy) DomainDelPrefix(tcommon.Address, kvdomains.KVDomain, []byte) error {
	return nil
}

func (w *ownedMutationWriterSpy) DomainPutOwned(_ tcommon.Address, _ kvdomains.KVDomain, key, value []byte) error {
	w.ownedPuts++
	w.putKey = key
	w.putValue = value
	return nil
}

func (w *ownedMutationWriterSpy) DomainDelOwned(_ tcommon.Address, _ kvdomains.KVDomain, key []byte) error {
	w.ownedDeletes++
	w.deleteKey = key
	return nil
}

func (w *ownedMutationWriterSpy) DomainPutEncodedOwned(_ tcommon.Address, _ kvdomains.KVDomain, key, value, encodedValue []byte) error {
	w.encodedPuts++
	w.putKey = key
	w.putValue = value
	w.encodedValue = encodedValue
	return nil
}

func TestCommitAccountKVLatestTransfersPlanStorage(t *testing.T) {
	putKey := []byte("put-key")
	putEntry := newKVEntry([]byte("put-value"), false)
	deleteKey := []byte("delete-key")
	plan := &accountKVCommitPlan{items: []kvCommitItem{
		{domain: kvdomains.SystemReward, logicalKey: putKey, entry: putEntry},
		{domain: kvdomains.ContractStorage, logicalKey: deleteKey, entry: kvEntry{deleted: true}},
	}}
	writer := new(ownedMutationWriterSpy)
	wrote, err := new(StateDB).commitAccountKVLatest(&stateObject{address: testAddr(0x7e)}, plan, writer)
	if err != nil || !wrote {
		t.Fatalf("commitAccountKVLatest wrote=%v err=%v", wrote, err)
	}
	if writer.regularPuts != 0 || writer.regularDeletes != 0 || writer.ownedPuts != 0 || writer.ownedDeletes != 1 || writer.encodedPuts != 1 {
		t.Fatalf("writer calls regular=%d/%d owned=%d/%d encoded=%d", writer.regularPuts, writer.regularDeletes, writer.ownedPuts, writer.ownedDeletes, writer.encodedPuts)
	}
	if &writer.putKey[0] != &putKey[0] || &writer.putValue[0] != &putEntry.val[0] || &writer.encodedValue[0] != &putEntry.wrapped[0] || &writer.deleteKey[0] != &deleteKey[0] {
		t.Fatal("commit path cloned storage before owned writer")
	}
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type countingKVIndexStore struct {
	ethdb.KeyValueStore
	puts         int
	deletes      int
	getsByDomain map[kvdomains.KVDomain]int
}

func (s *countingKVIndexStore) Get(key []byte) ([]byte, error) {
	if _, _, domain, _, ok := rawdb.DecodeStateKVLatestKey(key); ok {
		if s.getsByDomain == nil {
			s.getsByDomain = make(map[kvdomains.KVDomain]int)
		}
		s.getsByDomain[domain]++
	}
	return s.KeyValueStore.Get(key)
}

func (s *countingKVIndexStore) Put(key, value []byte) error {
	if _, _, _, _, ok := rawdb.DecodeStateKVLatestKey(key); ok {
		s.puts++
	}
	return s.KeyValueStore.Put(key, value)
}

func (s *countingKVIndexStore) Delete(key []byte) error {
	if _, _, _, _, ok := rawdb.DecodeStateKVLatestKey(key); ok {
		s.deletes++
	}
	return s.KeyValueStore.Delete(key)
}

func (s *countingKVIndexStore) resetCounts() {
	s.puts = 0
	s.deletes = 0
	clear(s.getsByDomain)
}

func TestAccountKVPendingPrefixSkipsContractStorageAndSystemDomains(t *testing.T) {
	batch := newAccountKVLatestBatch(rawdb.NewMemoryDatabase(), nil)
	batch.commitBlock = 1

	contract := testAddr(0x81)
	user := testAddr(0x82)

	// Populate >256 ContractStorage rows for a hot contract plus a few
	// account-local aux rows and a SystemDelegation row.
	for i := 0; i < 300; i++ {
		var key [32]byte
		key[0] = byte(i)
		key[1] = byte(i >> 8)
		batch.rememberPut(contract, 0, kvdomains.ContractStorage, key[:], []byte{1})
	}
	batch.rememberPut(user, 0, kvdomains.AccountAssetV2, []byte("1000001"), []byte{2})
	batch.rememberPut(tcommon.SystemAccountAddress, 0, kvdomains.SystemDelegation, []byte("del-a"), []byte{3})

	// Trigger lazy pendingPrefixes build via >4 account-local prefix scans.
	for range 6 {
		_ = batch.iterateLatestPrefix(user, 0, kvdomains.AccountAssetV2, nil, func(k, v []byte) (bool, error) {
			return true, nil
		})
	}

	batch.pendingPrefixMu.Lock()
	if len(batch.pendingPrefixes[contract.AccountID()]) != 0 {
		batch.pendingPrefixMu.Unlock()
		t.Fatalf("ContractStorage leaked into pendingPrefixes: %d entries", len(batch.pendingPrefixes[contract.AccountID()]))
	}
	if len(batch.pendingPrefixes[tcommon.SystemAccountAddress.AccountID()]) != 0 {
		batch.pendingPrefixMu.Unlock()
		t.Fatalf("SystemDelegation leaked into pendingPrefixes")
	}
	if len(batch.pendingPrefixes[user.AccountID()]) != 1 {
		batch.pendingPrefixMu.Unlock()
		t.Fatalf("AccountAssetV2 missing from pendingPrefixes: got %d, want 1", len(batch.pendingPrefixes[user.AccountID()]))
	}
	batch.pendingPrefixMu.Unlock()

	// Prefix scans on non-indexed domains (e.g. SystemDelegation, ContractStorage)
	// must still see pending puts/deletes via the direct scan fallback.
	gotDel := map[string]byte{}
	if err := batch.iterateLatestPrefix(tcommon.SystemAccountAddress, 0, kvdomains.SystemDelegation, []byte("del-"), func(k, v []byte) (bool, error) {
		gotDel[string(k)] = v[0]
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if gotDel["del-a"] != 3 {
		t.Fatalf("SystemDelegation fallback prefix scan missed pending row: %v", gotDel)
	}

	// Pruning contract storage must not remove indexed user rows and must keep
	// incremental pruning working when an indexed row is later pruned.
	batch.commitBlock = 2
	batch.rememberPut(user, 0, kvdomains.AccountAssetV2, []byte("1000002"), []byte{4})
	batch.prunePending(1)

	gotAssets := map[string]byte{}
	if err := batch.iterateLatestPrefix(user, 0, kvdomains.AccountAssetV2, nil, func(k, v []byte) (bool, error) {
		gotAssets[string(k)] = v[0]
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(gotAssets) != 1 || gotAssets["1000002"] != 4 {
		t.Fatalf("AccountAssetV2 after prune = %v, want {1000002:4}", gotAssets)
	}
}

func BenchmarkPrunePendingPrefixHotContractStorage(b *testing.B) {
	contract := testAddr(0x91)
	user := testAddr(0x92)
	const hotSlots = 2048

	batch := newAccountKVLatestBatch(rawdb.NewMemoryDatabase(), nil)
	batch.commitBlock = 1
	for i := 0; i < hotSlots; i++ {
		var key [32]byte
		binary.BigEndian.PutUint32(key[:4], uint32(i))
		batch.rememberPut(contract, 0, kvdomains.ContractStorage, key[:], []byte{1})
	}
	for i := 0; i < 8; i++ {
		batch.rememberPut(user, 0, kvdomains.AccountAssetV2, []byte{byte('a' + i)}, []byte{1})
	}
	for range 6 {
		_ = batch.iterateLatestPrefix(user, 0, kvdomains.AccountAssetV2, nil, func(k, v []byte) (bool, error) {
			return true, nil
		})
	}

	b.ReportAllocs()
	var slot [32]byte
	for i := 0; b.Loop(); i++ {
		batch.commitBlock = uint64(i + 2)
		binary.BigEndian.PutUint32(slot[:4], uint32(hotSlots+i))
		batch.rememberPut(contract, 0, kvdomains.ContractStorage, slot[:], []byte{1})
		batch.prunePending(uint64(i + 1))
	}
}

func TestAccountKVPendingOwnerDomainFilter(t *testing.T) {
	batch := newAccountKVLatestBatch(rawdb.NewMemoryDatabase(), nil)
	ownerA := testAddr(0xa1)
	ownerB := testAddr(0xa2)
	key1 := []byte("slot-1")
	key2 := []byte("slot-2")

	if batch.mayHavePendingKV(ownerA, kvdomains.ContractStorage) {
		t.Fatal("empty batch must report false")
	}

	// Put, overwrite (count unchanged), delete, and miss short-circuit.
	batch.commitBlock = 1
	batch.rememberPut(ownerA, 0, kvdomains.ContractStorage, key1, []byte("v1"))
	if !batch.mayHavePendingKV(ownerA, kvdomains.ContractStorage) {
		t.Fatal("inserted owner/domain must pass filter")
	}
	if batch.pendingFilterCount != 1 {
		t.Fatalf("pendingFilterCount=%d want 1", batch.pendingFilterCount)
	}
	batch.rememberPut(ownerA, 0, kvdomains.ContractStorage, key1, []byte("v2"))
	if batch.pendingFilterCount != 1 {
		t.Fatalf("overwrite changed pendingFilterCount=%d want 1", batch.pendingFilterCount)
	}
	batch.rememberDelete(ownerA, 0, kvdomains.ContractStorage, key1)
	batch.commitBlock = 2
	batch.rememberPut(ownerA, 0, kvdomains.ContractStorage, key2, []byte("v3"))
	if batch.pendingFilterCount != 2 {
		t.Fatalf("pendingFilterCount=%d want 2", batch.pendingFilterCount)
	}

	val, ok, err := batch.readLatest(ownerA, 0, kvdomains.ContractStorage, key1)
	if err != nil || ok || val != nil {
		t.Fatalf("deleted pending lookup got (%v, %v, %v)", val, ok, err)
	}
	val, ok, err = batch.readLatest(ownerA, 0, kvdomains.ContractStorage, key2)
	if err != nil || !ok || string(val) != "v3" {
		t.Fatalf("live pending lookup got (%q, %v, %v)", val, ok, err)
	}
	if pendingOwnerDomainBucket(ownerB.AccountID(), kvdomains.AccountAssetV2) != pendingOwnerDomainBucket(ownerA.AccountID(), kvdomains.ContractStorage) {
		if batch.mayHavePendingKV(ownerB, kvdomains.AccountAssetV2) {
			t.Fatal("unrelated (owner, domain) in distinct bucket should be filtered out")
		}
	}

	// Prune block 1 leaves block 2 alive, then prune block 2 drains completely.
	batch.prunePending(1)
	if batch.pendingFilterCount != 1 {
		t.Fatalf("after partial prune pendingFilterCount=%d want 1", batch.pendingFilterCount)
	}
	if !batch.mayHavePendingKV(ownerA, kvdomains.ContractStorage) {
		t.Fatal("remaining block 2 entry must still pass filter")
	}
	batch.prunePending(2)
	if batch.pendingFilterCount != 0 || batch.mayHavePendingKV(ownerA, kvdomains.ContractStorage) {
		t.Fatalf("after full prune count=%d mayHave=%v", batch.pendingFilterCount, batch.mayHavePendingKV(ownerA, kvdomains.ContractStorage))
	}

	// Direct map mutation without indexPendingKey falls back cleanly via count mismatch.
	batch.pending[accountKVLatestPendingLookupKey(ownerB, 0, kvdomains.SystemReward, key1)] = accountKVLatestPending{value: []byte("direct")}
	if !batch.mayHavePendingKV(ownerB, kvdomains.SystemReward) {
		t.Fatal("direct map mutation must bypass bucket filter via count mismatch")
	}
	if val, ok, err := batch.readLatest(ownerB, 0, kvdomains.SystemReward, key1); err != nil || !ok || string(val) != "direct" {
		t.Fatalf("direct map lookup failed: (%q, %v, %v)", val, ok, err)
	}
	batch.clearPending()
	if batch.pendingFilterCount != 0 || batch.pendingFilterSaturated {
		t.Fatal("clearPending did not reset filter")
	}

	// Bucket saturation triggers sticky fallback until drained or cleared.
	bucket := pendingOwnerDomainBucket(ownerA.AccountID(), kvdomains.ContractStorage)
	batch.pendingOwnerDomainFilter[bucket] = 65535
	batch.rememberPut(ownerA, 0, kvdomains.ContractStorage, key1, []byte("sat"))
	if !batch.pendingFilterSaturated {
		t.Fatal("expected bucket saturation flag on MaxUint16 overflow")
	}
	if !batch.mayHavePendingKV(ownerB, kvdomains.AccountAssetV2) {
		t.Fatal("saturated filter must conservatively allow lookups")
	}
	batch.prunePending(batch.commitBlock)
	if batch.pendingFilterSaturated || batch.pendingFilterCount != 0 {
		t.Fatalf("draining batch must clear saturation: sat=%v count=%d", batch.pendingFilterSaturated, batch.pendingFilterCount)
	}
}
