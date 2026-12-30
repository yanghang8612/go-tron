package state

import (
	"bytes"
	"encoding/binary"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type countingKVLatestReader struct {
	base  accountKVLatestGenerationReader
	reads int
}

func (r *countingKVLatestReader) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	return r.KVLatest(owner, 0, domain, key)
}

func (r *countingKVLatestReader) KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if domain == kvdomains.ContractStorage {
		r.reads++
	}
	return r.base.KVLatest(owner, generation, domain, key)
}

// STATE-07: Proposal 99 clean legacy migration avoids redundant latest-state
// lookups (2 reads total: 1 for absent 48B key + 1 for present 32B legacy key,
// 0 repeat lookups inside writeOptimizedStorageWithPrev), and CREATE2 TrxHash
// updates invalidate tvmStorageSlotKey automatically.
func TestTVMStorageProposal99NoRedundantLookupsAndCreate2Invalidation(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
	t.Cleanup(func() { _ = db.Close() })
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x81)
	slot := tcommon.Hash{31: 1}
	val := tcommon.Hash{31: 0xab}

	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 1})
	legacyKey := LegacyStorageRowKey(addr, slot, s.GetContract(addr))
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], val[:]); err != nil {
		t.Fatal(err)
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	// Prewarm ContractRuntime so metadata reads don't touch ContractStorage.
	if _, ok := s2.ContractRuntime(addr); !ok {
		t.Fatal("missing contract runtime")
	}
	counter := &countingKVLatestReader{base: defaultHotLatest(disk)}
	s2.accountKVLatestReader = counter

	store := &TVMStorage{Optimize: true, ProtectLegacyReads: false}
	got, exists, alias, err := store.Read(s2, addr, slot)
	if err != nil || !exists || alias || got != val {
		t.Fatalf("Proposal 99 Read: got=%x exists=%v alias=%v err=%v", got, exists, alias, err)
	}
	// Exactly 2 ContractStorage reads: 1 miss on 48B key + 1 hit on 32B legacy key.
	// Before STATE-07, SetAccountKV + DeleteAccountKV added 2 redundant reads (= 4).
	if counter.reads != 2 {
		t.Fatalf("Proposal 99 legacy migration ContractStorage reads = %d, want 2", counter.reads)
	}

	// Second Read hits v.slots with 0 reads and 0 allocs.
	got2, exists2, alias2, err := store.Read(s2, addr, slot)
	if err != nil || !exists2 || alias2 || got2 != val {
		t.Fatalf("cached Read: got=%x exists=%v alias=%v err=%v", got2, exists2, alias2, err)
	}
	if counter.reads != 2 {
		t.Fatalf("cached Read performed %d extra reads", counter.reads-2)
	}

	// Commit and verify both sp1- preimages and migrated state.
	root2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	optKey := OptimizedStorageRowKey(addr, slot, &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 1})
	if rawSlot, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optKey); err != nil || !ok || rawSlot != slot {
		t.Fatalf("opt preimage=(%x, %v, %v)", rawSlot, ok, err)
	}
	if rawSlot, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, legacyKey[:]); err != nil || !ok || rawSlot != slot {
		t.Fatalf("legacy preimage=(%x, %v, %v)", rawSlot, ok, err)
	}

	// Verify CREATE2 mid-tx TrxHash change updates addrHash in tvmStorageSlotKey so
	// stale slot cache from incarnation 1 is never served to incarnation 2.
	s3, err := New(root2, db)
	if err != nil {
		t.Fatal(err)
	}
	store3 := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if g, ex, _, err := store3.Read(s3, addr, slot); err != nil || !ex || g != val {
		t.Fatalf("incarnation 1 Read: got=%x ex=%v err=%v", g, ex, err)
	}
	// Simulate mid-tx contract metadata replacement with a new TrxHash.
	s3.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x22}, 32), Version: 1})
	if g, ex, _, err := store3.Read(s3, addr, slot); err != nil || ex || g != (tcommon.Hash{}) {
		t.Fatalf("incarnation 2 Read leaked incarnation 1 slot cache: got=%x ex=%v err=%v", g, ex, err)
	}
}

func BenchmarkTVMStorageOptimizedReadHit(b *testing.B) {
	s := newTestStateDB(b)
	addr := testAddr(0x82)
	slot := tcommon.Hash{31: 7}
	val := tcommon.Hash{31: 0x42}
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x33}, 32), Version: 1})
	store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if err := store.Write(s, addr, slot, val); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		b.Fatal(err)
	}
	// Warm ContractRuntime and v.slots.
	s.ContractRuntime(addr)
	benchStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if _, _, _, err := benchStore.Read(s, addr, slot); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, ex, alias, err := benchStore.Read(s, addr, slot)
		if err != nil || !ex || alias || got != val {
			b.Fatalf("Read=(%x,%v,%v,%v)", got, ex, alias, err)
		}
	}
}

func BenchmarkTVMStorageOptimizedReadWrite(b *testing.B) {
	s := newTestStateDB(b)
	addr := testAddr(0x83)
	slot := tcommon.Hash{31: 8}
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x44}, 32), Version: 1})
	initStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if err := initStore.Write(s, addr, slot, tcommon.Hash{31: 1}); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Commit(); err != nil {
		b.Fatal(err)
	}
	s.ContractRuntime(addr)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := s.Snapshot()
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if _, _, _, err := store.Read(s, addr, slot); err != nil {
			b.Fatal(err)
		}
		var nextVal tcommon.Hash
		binary.BigEndian.PutUint64(nextVal[24:], uint64(i+2))
		if err := store.Write(s, addr, slot, nextVal); err != nil {
			b.Fatal(err)
		}
		s.RevertToSnapshot(snap)
	}
}

// STATE-08: 256 sequential txs writing distinct nonzero slots + occasional zero writes,
// reverted zero writes, zero->nonzero->zero overwrites, and self-destruct.
func TestFinalizeTransaction256TxsHotContractZeroAndNonZero(t *testing.T) {
	s := newTestStateDB(t)
	hot := testAddr(0x84)
	victim := testAddr(0x85)
	s.CreateAccount(hot, corepb.AccountType_Contract)
	s.CreateAccount(victim, corepb.AccountType_Contract)

	for i := 0; i < 256; i++ {
		var slot, val tcommon.Hash
		binary.BigEndian.PutUint64(slot[24:], uint64(i+1))
		binary.BigEndian.PutUint64(val[24:], uint64(i+1000))
		s.SetState(hot, slot, val)
		if i%32 == 0 {
			// Overwrite to zero, verify exists=true before finalize, absent after.
			s.SetState(hot, slot, tcommon.Hash{})
			if _, exists := s.GetStateWithExist(hot, slot); !exists {
				t.Fatalf("tx %d: present-zero should read exists=true before FinalizeTransaction", i)
			}
		} else if i%32 == 1 {
			// Zero -> nonzero in same tx: must stay exists=true after finalize.
			s.SetState(hot, slot, tcommon.Hash{})
			s.SetState(hot, slot, val)
		} else if i%32 == 2 {
			// Reverted zero write: must restore nonzero exists=true after finalize.
			snap := s.Snapshot()
			s.SetState(hot, slot, tcommon.Hash{})
			s.RevertToSnapshot(snap)
		}
		s.FinalizeTransaction()
	}

	// Self-destruct still works on FinalizeTransaction.
	s.SelfDestruct(victim)
	s.FinalizeTransaction()
	if s.AccountExists(victim) {
		t.Fatal("self-destructed victim survived FinalizeTransaction")
	}

	for i := 0; i < 256; i++ {
		var slot, want tcommon.Hash
		binary.BigEndian.PutUint64(slot[24:], uint64(i+1))
		binary.BigEndian.PutUint64(want[24:], uint64(i+1000))
		got, exists := s.GetStateWithExist(hot, slot)
		if i%32 == 0 {
			if exists || got != (tcommon.Hash{}) {
				t.Fatalf("slot %d: got (%x, %v), want (0, false)", i, got, exists)
			}
		} else {
			if !exists || got != want {
				t.Fatalf("slot %d: got (%x, %v), want (%x, true)", i, got, exists, want)
			}
		}
	}
}

func BenchmarkFinalizeTransaction256TxsHotContract(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		s := newTestStateDB(b)
		hot := testAddr(0x86)
		s.CreateAccount(hot, corepb.AccountType_Contract)
		b.StartTimer()
		for tx := 0; tx < 256; tx++ {
			var slot, val tcommon.Hash
			binary.BigEndian.PutUint64(slot[24:], uint64(tx+1))
			binary.BigEndian.PutUint64(val[24:], uint64(tx+1000))
			s.SetState(hot, slot, val)
			s.FinalizeTransaction()
		}
	}
}

type putCountCommitmentDB struct {
	ethdb.Database
	latestPuts map[string]int
}

func (db *putCountCommitmentDB) Put(key, value []byte) error {
	if db.latestPuts != nil {
		if bytes.HasPrefix(key, []byte("kv3-")) || bytes.HasPrefix(key, []byte("state-account-latest-v1-")) {
			db.latestPuts[string(key)]++
		}
	}
	return db.Database.Put(key, value)
}

func (db *putCountCommitmentDB) NewBatch() ethdb.Batch {
	return &putCountBatch{Batch: db.Database.NewBatch(), parent: db}
}

func (db *putCountCommitmentDB) NewBatchWithSize(size int) ethdb.Batch {
	return &putCountBatch{Batch: db.Database.NewBatchWithSize(size), parent: db}
}

type putCountBatch struct {
	ethdb.Batch
	parent *putCountCommitmentDB
}

func (b *putCountBatch) Put(key, value []byte) error {
	if b.parent.latestPuts != nil {
		if bytes.HasPrefix(key, []byte("kv3-")) || bytes.HasPrefix(key, []byte("state-account-latest-v1-")) {
			b.parent.latestPuts[string(key)]++
		}
	}
	return b.Batch.Put(key, value)
}

// STATE-11: Verify byte-identical DB contents, StateCommitmentHead, Root, and
// UnwindMuHashCommitment between materialized and pre-materialized commits
// (sync, async LayerView, async Buffer), PLUS CapturedCommit.Fold(separateFreshDB)
// still materializing properly.
func TestMuHashPreMaterializedSyncAsyncAndFreshDBParity(t *testing.T) {
	addr1 := testAddr(0x91)
	addr2 := testAddr(0x92)
	slot1 := tcommon.Hash{31: 1}
	slot2 := tcommon.Hash{31: 2}
	val1 := tcommon.Hash{31: 0xaa}
	val2 := tcommon.Hash{31: 0xbb}
	b1Hash := tcommon.Hash{31: 0x11}
	b2Hash := tcommon.Hash{31: 0x22}

	dumpKV := func(t *testing.T, db ethdb.Iteratee) map[string][]byte {
		t.Helper()
		out := make(map[string][]byte)
		it := db.NewIterator(nil, nil)
		defer it.Release()
		for it.Next() {
			out[string(it.Key())] = bytes.Clone(it.Value())
		}
		if err := it.Error(); err != nil {
			t.Fatal(err)
		}
		return out
	}

	// Reference: sync commit with full materialization (via deferred FlushLatestDomain
	// no-op so ApplyMuHashCommitment runs with materialize=true!).
	refDisk := ethrawdb.NewMemoryDatabase()
	refBuf := blockbuffer.New(refDisk)
	refDB := NewDatabase(refDisk)
	t.Cleanup(func() { _ = refDB.Close() })
	refS, err := New(tcommon.Hash{}, refDB)
	if err != nil {
		t.Fatal(err)
	}
	refS.SetAccountKVIndexStore(refBuf)
	refScope := refS.NewCommitScope()
	defer refScope.Discard()

	refBuf.BeginBlock(b1Hash, 1)
	refS.CreateAccount(addr1, corepb.AccountType_Contract)
	refS.AddBalance(addr1, 1000)
	refS.SetState(addr1, slot1, val1)
	refS.CreateAccount(addr2, corepb.AccountType_Normal)
	refS.AddBalance(addr2, 500)
	refRoot1, _, err := refS.CommitWithStatsOptionsInScope(refScope, CommitOptions{
		BlockNumber:       1,
		BlockHash:         b1Hash,
		CommitmentTxNum:   1,
		FlushLatestDomain: func() error { return nil },
	})
	if err != nil {
		t.Fatalf("ref block 1: %v", err)
	}
	if err := refScope.FlushLatest(); err != nil {
		t.Fatal(err)
	}
	refBuf.CommitBlock()
	if err := refBuf.Flush(refDisk); err != nil {
		t.Fatal(err)
	}

	// Candidate 1: normal sync commit (uses ApplyMuHashCommitmentPreMaterialized).
	syncDisk := ethrawdb.NewMemoryDatabase()
	syncBuf := blockbuffer.New(syncDisk)
	syncDB := NewDatabase(syncDisk)
	t.Cleanup(func() { _ = syncDB.Close() })
	syncS, err := New(tcommon.Hash{}, syncDB)
	if err != nil {
		t.Fatal(err)
	}
	syncS.SetAccountKVIndexStore(syncBuf)
	syncBuf.BeginBlock(b1Hash, 1)
	syncS.CreateAccount(addr1, corepb.AccountType_Contract)
	syncS.AddBalance(addr1, 1000)
	syncS.SetState(addr1, slot1, val1)
	syncS.CreateAccount(addr2, corepb.AccountType_Normal)
	syncS.AddBalance(addr2, 500)
	syncRoot1, _, err := syncS.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     1,
		BlockHash:       b1Hash,
		CommitmentTxNum: 1,
	})
	if err != nil {
		t.Fatalf("sync pre-materialized block 1: %v", err)
	}
	syncBuf.CommitBlock()
	if err := syncBuf.Flush(syncDisk); err != nil {
		t.Fatal(err)
	}
	if syncRoot1 != refRoot1 {
		t.Fatalf("sync pre-materialized root=%s, want %s", syncRoot1.Hex(), refRoot1.Hex())
	}
	refDump := dumpKV(t, refDisk)
	syncDump := dumpKV(t, syncDisk)
	if len(syncDump) != len(refDump) {
		t.Fatalf("sync DB key count=%d, want %d", len(syncDump), len(refDump))
	}
	for k, wv := range refDump {
		if gv, ok := syncDump[k]; !ok || !bytes.Equal(gv, wv) {
			t.Fatalf("sync DB mismatch key %x: got (%x, %v), want %x", k, gv, ok, wv)
		}
	}

	// Candidate 2: async deferFold commit folded via LayerView (uses pre-materialized path).
	asyncDisk := ethrawdb.NewMemoryDatabase()
	asyncBuf := blockbuffer.New(asyncDisk)
	asyncDB := NewDatabase(asyncDisk)
	t.Cleanup(func() { _ = asyncDB.Close() })
	asyncS, err := New(tcommon.Hash{}, asyncDB)
	if err != nil {
		t.Fatal(err)
	}
	asyncS.SetAccountKVIndexStore(asyncBuf)
	asyncBuf.BeginBlock(b1Hash, 1)
	layer1, okLayer := asyncBuf.NewestInflight()
	if !okLayer {
		t.Fatal("missing inflight layer")
	}
	asyncS.CreateAccount(addr1, corepb.AccountType_Contract)
	asyncS.AddBalance(addr1, 1000)
	asyncS.SetState(addr1, slot1, val1)
	asyncS.CreateAccount(addr2, corepb.AccountType_Normal)
	asyncS.AddBalance(addr2, 500)
	asyncS.SetDeferFold(true)
	if _, _, err := asyncS.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     1,
		BlockHash:       b1Hash,
		CommitmentTxNum: 1,
	}); err != nil {
		t.Fatalf("async deferFold commit: %v", err)
	}
	captured := asyncS.TakeCapturedFold()
	if captured == nil || !captured.preMaterialized {
		t.Fatalf("expected preMaterialized CapturedCommit, got %+v", captured)
	}
	lv := asyncBuf.ViewLayer(layer1)
	asyncRoot1, err := captured.Fold(lv)
	if err != nil {
		t.Fatalf("async Fold(LayerView): %v", err)
	}
	asyncBuf.CommitBlock()
	if err := asyncBuf.Flush(asyncDisk); err != nil {
		t.Fatal(err)
	}
	if asyncRoot1 != refRoot1 {
		t.Fatalf("async pre-materialized root=%s, want %s", asyncRoot1.Hex(), refRoot1.Hex())
	}
	asyncDump := dumpKV(t, asyncDisk)
	if len(asyncDump) != len(refDump) {
		t.Fatalf("async DB key count=%d, want %d", len(asyncDump), len(refDump))
	}
	for k, wv := range refDump {
		if gv, ok := asyncDump[k]; !ok || !bytes.Equal(gv, wv) {
			t.Fatalf("async DB mismatch key %x", k)
		}
	}

	// Candidate 3: CapturedCommit.Fold(separateFreshDB) MUST still materialize every delta!
	freshSourceDisk := ethrawdb.NewMemoryDatabase()
	freshSourceBuf := blockbuffer.New(freshSourceDisk)
	freshSourceDB := NewDatabase(freshSourceDisk)
	t.Cleanup(func() { _ = freshSourceDB.Close() })
	freshSourceS, err := New(tcommon.Hash{}, freshSourceDB)
	if err != nil {
		t.Fatal(err)
	}
	freshSourceS.SetAccountKVIndexStore(freshSourceBuf)
	freshSourceBuf.BeginBlock(b1Hash, 1)
	freshSourceS.CreateAccount(addr1, corepb.AccountType_Contract)
	freshSourceS.AddBalance(addr1, 1000)
	freshSourceS.SetState(addr1, slot1, val1)
	freshSourceS.CreateAccount(addr2, corepb.AccountType_Normal)
	freshSourceS.AddBalance(addr2, 500)
	freshSourceS.SetDeferFold(true)
	if _, _, err := freshSourceS.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     1,
		BlockHash:       b1Hash,
		CommitmentTxNum: 1,
	}); err != nil {
		t.Fatal(err)
	}
	capturedForFresh := freshSourceS.TakeCapturedFold()
	separateFreshDB := ethrawdb.NewMemoryDatabase()
	if err := rawdb.InitializeStateCommitment(separateFreshDB); err != nil {
		t.Fatal(err)
	}
	freshRoot1, err := capturedForFresh.Fold(separateFreshDB)
	if err != nil {
		t.Fatalf("Fold(separateFreshDB): %v", err)
	}
	if freshRoot1 != refRoot1 {
		t.Fatalf("Fold(separateFreshDB) root=%s, want %s", freshRoot1.Hex(), refRoot1.Hex())
	}
	// Verify separateFreshDB actually materialized the account & storage rows!
	if _, ok, err := rawdb.ReadStateAccountLatest(separateFreshDB, addr1); err != nil || !ok {
		t.Fatalf("separateFreshDB failed to materialize addr1: ok=%v err=%v", ok, err)
	}
	// Rebuild full MuHash from scratch on separateFreshDB to verify 100% physical match!
	rebuilt, err := statedomains.RebuildMuHashCommitment(separateFreshDB)
	if err != nil || rebuilt != refRoot1 {
		t.Fatalf("separateFreshDB rebuilt root=%s err=%v, want %s", rebuilt.Hex(), err, refRoot1.Hex())
	}

	// Verify block 2 + UnwindMuHashCommitment back to block 1 works cleanly on syncDisk!
	syncS2, err := New(syncRoot1, syncDB)
	if err != nil {
		t.Fatal(err)
	}
	syncBuf2 := blockbuffer.New(syncDisk)
	syncS2.SetAccountKVIndexStore(syncBuf2)
	syncBuf2.BeginBlock(b2Hash, 2)
	syncS2.BeginDomainChangeJournalCapture(syncBuf2, 2, b2Hash, 2, 2)
	mark2 := syncS2.DomainChangeJournalMark()
	syncS2.SetState(addr1, slot2, val2)
	syncS2.AddBalance(addr2, 250)
	if err := syncS2.FlushDomainChangesSince(mark2, 2); err != nil {
		t.Fatal(err)
	}
	_, _, err = syncS2.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     2,
		BlockHash:       b2Hash,
		ParentHash:      b1Hash,
		CommitmentTxNum: 2,
	})
	if err != nil {
		t.Fatalf("sync block 2: %v", err)
	}
	syncBuf2.CommitBlock()
	if err := syncBuf2.Flush(syncDisk); err != nil {
		t.Fatal(err)
	}
	unwoundRoot, err := statedomains.UnwindMuHashCommitment(
		syncDisk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		syncRoot1,
	)
	if err != nil || unwoundRoot != syncRoot1 {
		t.Fatalf("UnwindMuHashCommitment=%s err=%v, want %s", unwoundRoot.Hex(), err, syncRoot1.Hex())
	}

	// Verify ApplyMuHashCommitmentPreMaterialized rejects updates without BeforeKnown,
	// writes 0 duplicate latest keys when the physical row is pre-seeded, and produces
	// a commitment root identical to RebuildMuHashCommitment.
	probeDisk := ethrawdb.NewMemoryDatabase()
	if err := rawdb.InitializeStateCommitment(probeDisk); err != nil {
		t.Fatal(err)
	}
	probe := &putCountCommitmentDB{Database: probeDisk, latestPuts: make(map[string]int)}
	updKey := rawdb.StateKVLatestCommitmentKey(addr1, 0, kvdomains.ContractStorage, slot1[:])
	updVal := rawdb.EncodeStateKVLatestValue(val1[:])
	noBefore := rawdb.NewStateCommitmentPut(updKey, updVal)
	if _, err := statedomains.ApplyMuHashCommitmentPreMaterialized(probe, []rawdb.StateCommitmentUpdate{
		noBefore,
	}, statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1}); err == nil {
		t.Fatal("expected ApplyMuHashCommitmentPreMaterialized to reject update lacking BeforeKnown")
	}
	// Seed the physical row first (matching accountKVLatestWriter.flush()), reset
	// write counter, fold pre-materialized, and assert RebuildMuHashCommitment matches!
	if err := rawdb.WriteStateKVLatest(probeDisk, addr1, 0, kvdomains.ContractStorage, slot1[:], val1[:]); err != nil {
		t.Fatal(err)
	}
	clear(probe.latestPuts)
	withBefore := rawdb.NewStateCommitmentPut(updKey, updVal)
	withBefore.BeforeKnown = true
	withBefore.BeforeExists = false
	preRoot, err := statedomains.ApplyMuHashCommitmentPreMaterialized(probe, []rawdb.StateCommitmentUpdate{
		withBefore,
	}, statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(probe.latestPuts) != 0 {
		t.Fatalf("ApplyMuHashCommitmentPreMaterialized wrote %d duplicate latest keys, want 0", len(probe.latestPuts))
	}
	rebuiltProbe, err := statedomains.RebuildMuHashCommitment(probeDisk)
	if err != nil || rebuiltProbe != preRoot {
		t.Fatalf("RebuildMuHashCommitment=%s err=%v, want %s", rebuiltProbe.Hex(), err, preRoot.Hex())
	}

	// Instrument the active commit target directly (WITHOUT a coalescing private
	// blockbuffer in front) and compare normal pre-materialized commit (1x write per
	// key) against a forced full-materialization control (2x writes per key).
	runDirectActiveLayer := func(forceFullMaterialize bool) (tcommon.Hash, map[string]int) {
		directDisk := ethrawdb.NewMemoryDatabase()
		directProbe := &putCountCommitmentDB{Database: directDisk, latestPuts: make(map[string]int)}
		directDB := NewDatabase(directProbe)
		t.Cleanup(func() { _ = directDB.Close() })
		ds, err := New(tcommon.Hash{}, directDB)
		if err != nil {
			t.Fatal(err)
		}
		ds.SetAccountKVIndexStore(directProbe)
		// Construct a direct CommitScope (atomicBuffer == nil) bound straight to directProbe
		// so duplicate Put() calls are counted directly without blockbuffer coalescing.
		directScope := &CommitScope{
			state:           ds,
			history:         NewDomainHistoryState(ds, 0),
			commitment:      &commitScopeCommitment{},
			commitmentState: NewDomainCommitmentState(ds),
		}
		directScope.latestWriter = newAccountKVLatestDomainBatch(directProbe, func(owner tcommon.Address) (uint64, error) {
			return directScope.generationResolver(owner)
		}, &ds.changeSet, nil)
		directScope.latestReader = &commitScopeLatestReader{writer: directScope.latestWriter, state: ds}
		directScope.tx = statedomains.NewSharedDomainTx(statedomains.SharedDomainTxConfig{
			Latest:          directScope.latestReader,
			Writer:          directScope.latestWriter,
			History:         directScope.history,
			Commitment:      directScope.commitment,
			UnindexedWrites: true,
		})
		ds.setAccountKVLatestView(directScope.latestReader, directScope.latestReader)
		ds.flatLatestReader = directScope.latestReader
		defer directScope.Discard()

		ds.CreateAccount(addr1, corepb.AccountType_Contract)
		ds.SetState(addr1, slot1, val1)
		opts := CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1}
		if forceFullMaterialize {
			opts.FlushLatestDomain = func() error { return directScope.FlushLatest() }
		}
		r, _, err := ds.CommitWithStatsOptionsInScope(directScope, opts)
		if err != nil {
			t.Fatalf("direct commit (forceFull=%v): %v", forceFullMaterialize, err)
		}
		return r, directProbe.latestPuts
	}

	preActiveRoot, preCounts := runDirectActiveLayer(false)
	fullActiveRoot, fullCounts := runDirectActiveLayer(true)
	if preActiveRoot != fullActiveRoot {
		t.Fatalf("direct active layer root mismatch: pre=%s full=%s", preActiveRoot.Hex(), fullActiveRoot.Hex())
	}
	if len(preCounts) == 0 || len(preCounts) != len(fullCounts) {
		t.Fatalf("direct active layer key counts: pre=%v full=%v", preCounts, fullCounts)
	}
	for k, n := range preCounts {
		if n != 1 {
			t.Fatalf("pre-materialized active layer wrote key %x %d times, want 1", k, n)
		}
		if fullCounts[k] != 2 {
			t.Fatalf("forced full-materialization control wrote key %x %d times, want 2", k, fullCounts[k])
		}
	}
}

func BenchmarkStateDBCommitPreMaterialized(b *testing.B) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	b.Cleanup(func() { _ = db.Close() })
	buf := blockbuffer.New(disk)
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		b.Fatal(err)
	}
	s.SetAccountKVIndexStore(buf)
	contract := testAddr(0x95)
	buf.BeginBlock(tcommon.Hash{31: 1}, 1)
	s.CreateAccount(contract, corepb.AccountType_Contract)
	if _, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: tcommon.Hash{31: 1}, CommitmentTxNum: 1}); err != nil {
		b.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.Flush(disk); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	parentHash := tcommon.Hash{31: 1}
	for i := 0; i < b.N; i++ {
		blockNum := uint64(i + 2)
		var bh tcommon.Hash
		binary.BigEndian.PutUint64(bh[24:], blockNum)
		buf.BeginBlock(bh, blockNum)
		for k := 0; k < 64; k++ {
			var slot, val tcommon.Hash
			binary.BigEndian.PutUint64(slot[24:], uint64(k+1))
			binary.BigEndian.PutUint64(val[24:], blockNum*1000+uint64(k))
			s.SetState(contract, slot, val)
		}
		if _, _, err := s.CommitWithStatsOptions(CommitOptions{
			BlockNumber:     blockNum,
			BlockHash:       bh,
			ParentHash:      parentHash,
			CommitmentTxNum: blockNum,
		}); err != nil {
			b.Fatal(err)
		}
		buf.CommitBlock()
		if (i+1)%64 == 0 {
			if err := buf.Flush(disk); err != nil {
				b.Fatal(err)
			}
		}
		parentHash = bh
	}
}

func BenchmarkStateDBCommitAccountMutations(b *testing.B) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	buf := blockbuffer.New(disk)
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	s.SetAccountKVIndexStore(buf)
	scope := s.NewCommitScope()
	b.Cleanup(func() {
		_ = scope.Close()
		_ = db.Close()
	})

	const numAccounts = 256
	addrs := make([]tcommon.Address, numAccounts)
	buf.BeginBlock(tcommon.Hash{31: 1}, 1)
	for j := 0; j < numAccounts; j++ {
		var addr tcommon.Address
		addr[0] = 0x41
		binary.BigEndian.PutUint64(addr[13:], uint64(j+1))
		addrs[j] = addr
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 1_000_000)
	}
	if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:     1,
		BlockHash:       tcommon.Hash{31: 1},
		CommitmentTxNum: 1,
	}); err != nil {
		b.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.Flush(disk); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	parentHash := tcommon.Hash{31: 1}
	for i := 0; i < b.N; i++ {
		blockNum := uint64(i + 2)
		var bh tcommon.Hash
		binary.BigEndian.PutUint64(bh[24:], blockNum)
		buf.BeginBlock(bh, blockNum)
		for _, addr := range addrs {
			s.AddBalance(addr, 1)
		}
		if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:     blockNum,
			BlockHash:       bh,
			ParentHash:      parentHash,
			CommitmentTxNum: blockNum,
		}); err != nil {
			b.Fatal(err)
		}
		buf.CommitBlock()
		if (i+1)%64 == 0 {
			if err := buf.Flush(disk); err != nil {
				b.Fatal(err)
			}
		}
		parentHash = bh
	}
}
