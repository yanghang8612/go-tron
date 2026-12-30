package state

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestHistoricalOwnerDeletionWindow(t *testing.T) {
	f := newHistoryFixture(t)
	addr, key, domain := testAddr(31), []byte("item"), kvdomains.ContractRuntimeState
	f.applyBlock(common.Hash{1}, func(s *StateDB) {
		s.AddBalance(addr, 1)
		s.PutWitness(addr, "old")
		s.FlushWitnesses()
		requireStorageOK(t, s.SetAccountKV(addr, domain, key, []byte("old")))
	})
	f.applyBlock(common.Hash{2}, func(s *StateDB) { s.DeleteAccount(addr) })
	if val, ok, err := rawdb.ReadStateKVLatest(f.disk, addr, 0, domain, key); err != nil || !ok || string(val) != "old" {
		t.Fatalf("expected retained physical KV row, got %q/%v/%v", val, ok, err)
	}
	check := func(block uint64, want string) {
		t.Helper()
		r := f.reader()
		val, ok, err := r.AccountKVAt(addr, domain, key, block)
		if err != nil || ok != (want != "") || string(val) != want {
			t.Fatalf("block %d head %d point = %q/%v/%v", block, f.head, val, ok, err)
		}
		batch, err := r.AccountKVBatchAt(addr, domain, [][]byte{key}, block)
		if err != nil || string(batch["item"]) != want || (len(batch) != 0) != ok {
			t.Fatalf("block %d batch = %v/%v", block, batch, err)
		}
		for _, byTx := range []bool{false, true} {
			view := historicalLatestView{reader: r, blockNum: block, useTxNum: byTx, targetTxNum: block}
			var rows []string
			requireStorageOK(t, view.DomainIterate(addr, domain, nil, func(k, v []byte) (bool, error) {
				rows = append(rows, string(k)+"="+string(v))
				return true, nil
			}))
			if (!ok && len(rows) != 0) || (ok && !slices.Equal(rows, []string{"item=" + want})) {
				t.Fatalf("block %d byTx %t rows = %v", block, byTx, rows)
			}
			got, found, err := view.GetLatest(addr, domain, key)
			if err != nil || found != ok || string(got) != want {
				t.Fatalf("view point = %q/%v/%v", got, found, err)
			}
		}
		w, err := r.WitnessAt(addr, block)
		if err != nil || (w != nil) != (want == "old") {
			t.Fatalf("block %d witness = %v/%v", block, w, err)
		}
	}
	check(2, "")
	check(1, "old")
	f.applyBlock(common.Hash{3}, func(s *StateDB) { s.AddBalance(testAddr(32), 1) })
	check(2, "")
	f.applyBlock(common.Hash{4}, func(s *StateDB) {
		s.AddBalance(addr, 2)
		requireStorageOK(t, s.SetAccountKV(addr, domain, key, []byte("new")))
	})
	check(1, "old")
	check(2, "")
	check(3, "")
	check(4, "new")
}

type latestOnlyHistory struct {
	emptyColdTxRangeStub
	disk readerDB
}

func (*latestOnlyHistory) LatestStateTxNum() (uint64, bool, error) { return 99, true, nil }
func (c *latestOnlyHistory) GetAccountLatest(a common.Address, tx uint64) ([]byte, bool, error) {
	if tx != 99 {
		return nil, false, ErrStateDomainHistoryUnavailable
	}
	return rawdb.ReadStateAccountLatest(c.disk, a)
}
func (c *latestOnlyHistory) GetKVLatest(d kvdomains.KVDomain, a common.Address, g uint64, k []byte, tx uint64) ([]byte, bool, error) {
	if tx != 99 {
		return nil, false, ErrStateDomainHistoryUnavailable
	}
	return rawdb.ReadStateKVLatest(c.disk, a, g, d, k)
}
func (c *latestOnlyHistory) IterateKVLatestPrefix(d kvdomains.KVDomain, a common.Address, g uint64, p []byte, tx uint64, fn func([]byte, []byte) (bool, error)) error {
	if tx != 99 {
		return ErrStateDomainHistoryUnavailable
	}
	return rawdb.IterateStateKVLatest(c.disk, a, g, d, p, fn)
}
func (c *latestOnlyHistory) GetKVGeneration(a common.Address, tx uint64) (uint64, bool, error) {
	return rawdb.ReadStateKVGeneration(c.disk, a)
}
func (c *latestOnlyHistory) GetCode(h common.Hash, tx uint64) ([]byte, bool, error) {
	if tx != 99 {
		return nil, false, ErrStateDomainHistoryUnavailable
	}
	return rawdb.ReadStateCodeStrict(c.disk, h)
}

func TestHeadLatestSplitDomainsAndOwnership(t *testing.T) {
	f := newHistoryFixture(t)
	addr, w := testAddr(14), testAddr(15)
	code := []byte{0x60, 0x02}
	f.applyBlock(common.Hash{1}, func(s *StateDB) {
		s.AddBalance(addr, 101)
		s.SetCode(addr, code)
		s.SetVotes(addr, []*corepb.Vote{{VoteAddress: w[:], VoteCount: 7}})
		s.SetPermissions(addr, &corepb.Permission{Threshold: 1, Keys: []*corepb.Key{{Address: addr[:], Weight: 1}}}, nil, nil)
		s.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 123)
		s.AddUnfreezeV2(addr, corepb.ResourceCode_ENERGY, 456, 99)
		s.FreezeV1Bandwidth(addr, 22, 30)
		s.FreezeV1TronPower(addr, 45, 60)
		s.AddFrozenSupply(addr, []*corepb.Account_Frozen{{FrozenBalance: 99, ExpireTime: 200}})
		s.SetEnergyUsage(addr, 777)
		s.SetTRC10BalanceLegacyAndV2(addr, []byte("asset"), 1000001, 8)
		s.SetFreeAssetNetUsage(addr, "asset", 1)
		s.SetFreeAssetNetUsageV2(addr, "1000001", 2)
		s.SetLatestAssetOperationTime(addr, "asset", 3)
		s.SetLatestAssetOperationTimeV2(addr, "1000001", 4)
	})
	want := f.state.GetAccount(addr).Copy()
	hot := rawdb.NewMemoryDatabase()
	defer hot.Close()
	r := NewPersistentHistoryReaderWithColdHistory(hot, nil, 7, &latestOnlyHistory{disk: f.disk})
	for _, block := range []uint64{7, 9} {
		if balance, err := r.BalanceAt(addr, block); err != nil || balance != 101 {
			t.Fatalf("balance %d/%v", balance, err)
		}
		narrow, err := r.AccountAtDomains(addr, block, kvdomains.AccountVotesAux, kvdomains.AccountResourceAux)
		if err != nil || narrow == nil || len(narrow.Proto().Votes) != 1 || narrow.Proto().GetAccountResource().GetEnergyUsage() != 777 || len(narrow.Proto().FrozenV2) != 0 {
			t.Fatalf("narrow = %v/%v", narrow, err)
		}
		full, err := r.AccountAt(addr, block)
		if err != nil || full == nil || !proto.Equal(full.Proto(), want.Proto()) {
			t.Fatalf("full account = %v/%v, want %v", full, err, want)
		}
		full.Proto().Votes[0].VoteCount = 999
		full.Proto().Balance = 0
		again, err := r.AccountAt(addr, block)
		if err != nil || !proto.Equal(again.Proto(), want.Proto()) {
			t.Fatalf("cached account changed: %v/%v", again, err)
		}
		after, err := r.AccountAtDomains(addr, block, kvdomains.AccountVotesAux)
		if err != nil || !proto.Equal(after.Proto(), want.Proto()) {
			t.Fatalf("cached superset changed: %v/%v", after, err)
		}
		for range 2 {
			out, err := r.CodeAt(addr, block)
			if err != nil || !bytes.Equal(out, code) {
				t.Fatalf("code = %x/%v", out, err)
			}
			out[0] = 0xff
		}
	}
}

func TestMixedLatestPrefixAndShieldedPredecessor(t *testing.T) {
	f := newHistoryFixture(t)
	hot, cold := f.disk, rawdb.NewMemoryDatabase()
	defer cold.Close()
	a, d := common.SystemAccountAddress, kvdomains.SystemShielded
	f.applyBlock(common.Hash{1}, func(s *StateDB) { s.AddBalance(a, 1) })
	for _, n := range []byte{1, 3, 5} {
		requireStorageOK(t, rawdb.WriteStateKVLatest(cold, a, 0, d, rawdb.ShieldedRootChangeStateKey(uint64(n)), bytes.Repeat([]byte{n}, 32)))
	}
	for _, n := range []byte{3, 4, 8} {
		requireStorageOK(t, rawdb.WriteStateKVLatest(hot, a, 0, d, rawdb.ShieldedRootChangeStateKey(uint64(n)), bytes.Repeat([]byte{n + 10}, 32)))
	}
	r := NewPersistentHistoryReaderWithColdHistory(hot, nil, 10, &latestOnlyHistory{disk: cold})
	var got []byte
	requireStorageOK(t, r.AccountKVPrefixAt(a, d, rawdb.ShieldedRootChangePrefix(), 10, func(k, v []byte) (bool, error) {
		got = append(got, v[0])
		return true, nil
	}))
	if !bytes.Equal(got, []byte{1, 13, 14, 5, 18}) {
		t.Fatalf("order/precedence = %v", got)
	}
	calls := 0
	requireStorageOK(t, r.AccountKVPrefixAt(a, d, nil, 10, func(k, v []byte) (bool, error) { calls++; return false, nil }))
	if calls != 1 {
		t.Fatalf("early stop called %d times", calls)
	}
	s := newTestStateDB(t)
	s.SetHistoricalLatestView(r, 10)
	for n, want := range map[int64]byte{2: 1, 3: 13, 4: 14, 7: 5, 10: 18} {
		root, ok, err := s.ReadMerkleTreeRootByBlockStrict(n)
		if err != nil || !ok || !bytes.Equal(root, bytes.Repeat([]byte{want}, 32)) {
			t.Fatalf("height %d = %x/%v/%v", n, root, ok, err)
		}
	}
	key, _, ok, err := iterateKVBefore(func(_ []byte, fn func([]byte, []byte) (bool, error)) error {
		for _, k := range []byte{9, 4, 2} {
			if cont, err := fn([]byte{k}, nil); err != nil || !cont {
				return err
			}
		}
		return nil
	}, nil, []byte{5})
	if err != nil || !ok || !bytes.Equal(key, []byte{4}) {
		t.Fatalf("unordered predecessor = %x/%v/%v", key, ok, err)
	}
}

func TestHistoryUnavailablePropagates(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	r := NewPersistentHistoryReader(db, nil, 4)
	a := testAddr(9)
	check := func(err error) {
		t.Helper()
		if !errors.Is(err, ErrStateDomainHistoryUnavailable) {
			t.Fatalf("expected unavailable, got %v", err)
		}
	}
	_, _, err := r.AccountKVAt(a, kvdomains.ContractMetadata, nil, 2)
	check(err)
	_, err = r.AccountKVBatchAt(a, kvdomains.ContractMetadata, [][]byte{nil}, 2)
	check(err)
	_, err = r.AccountKVBatchAt(a, kvdomains.ContractMetadata, nil, 2)
	check(err)
	_, err = r.ContractAt(a, 2)
	check(err)
	_, err = r.WitnessIndexAt(2)
	check(err)
	_, err = r.ActiveWitnessesAt(2)
	check(err)
	_, err = r.WitnessAt(a, 2)
	check(err)
	_, err = r.VotesIndexAt(2)
	check(err)
	_, err = r.VotesAt(a, 2)
	check(err)
	_, _, err = r.PendingVoteDeltasAt(2)
	check(err)
	r.SetHotHistoryReader(emptyHotStateHistoryStub{})
	_, err = r.ContractAt(a, 4)
	check(err)
}

type retryFlagsLatest struct {
	hotStateLatestReader
	fail string
}

func (l *retryFlagsLatest) KVLatest(a common.Address, g uint64, d kvdomains.KVDomain, k []byte) ([]byte, bool, error) {
	if string(k) == l.fail {
		l.fail = ""
		return nil, false, errors.New("retry")
	}
	return []byte{0, 0, 0, 0, 0, 0, 0, 1}, true, nil
}
func TestStorageOptimizationRetriesFailedFlags(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	for _, flag := range []string{"maintenance_time_interval", "allow_optimize_tvm_storage", "allow_optimize_tvm_storage_key"} {
		r := NewPersistentHistoryReader(db, nil, 1)
		r.latest = &retryFlagsLatest{r.latest, flag}
		if _, err := r.storageOptimizationPossiblyEnabledAt(1); err == nil || r.headStorageOptKnown {
			t.Fatalf("%s failed read was cached", flag)
		}
		if enabled, err := r.storageOptimizationPossiblyEnabledAt(1); err != nil || !enabled || !r.headStorageOptKnown {
			t.Fatalf("%s retry = %t/%v", flag, enabled, err)
		}
	}
}

type corruptColdCode struct {
	emptyColdTxRangeStub
	code []byte
}

func (*corruptColdCode) LatestStateTxNum() (uint64, bool, error) { return 99, true, nil }
func (c *corruptColdCode) GetCode(common.Hash, uint64) ([]byte, bool, error) {
	return c.code, true, nil
}

func TestHistoryVerifiesCodeHashAndEmptySentinel(t *testing.T) {
	hot := rawdb.NewMemoryDatabase()
	defer hot.Close()
	want, wrong := common.Keccak256([]byte{1}), []byte{2}
	r := NewPersistentHistoryReaderWithColdHistory(hot, nil, 7, &corruptColdCode{code: wrong})
	for _, h := range []common.Hash{{}, emptyCodeHash} {
		if code, err := r.readCodeByHashAtBlock(h, 7); err != nil || code != nil {
			t.Fatalf("empty code = %x/%v", code, err)
		}
	}
	for _, source := range []string{"cold", "hot"} {
		if source == "hot" {
			r.coldHistory = nil
			r.latest = &recordingHotStateLatestReader{code: map[common.Hash][]byte{want: wrong}}
		}
		var bad *StateCodeCorruptError
		if code, err := r.readCodeByHashAtBlock(want, 7); code != nil || !errors.As(err, &bad) || bad.Hash != want || bad.Actual != common.Keccak256(wrong) {
			t.Fatalf("mismatched code = %x/%v", code, err)
		}
	}
}

func TestTemporalDomainsRejectMissingCoverage(t *testing.T) {
	f := newHistoryFixture(t)
	addr, domain, key := testAddr(20), kvdomains.SystemReward, []byte("reward")
	for _, n := range []byte{1, 2} {
		f.applyBlock(common.Hash{n}, func(s *StateDB) { requireStorageOK(t, s.SetAccountKV(addr, domain, key, []byte{n})) })
	}
	tx := f.state.TemporalDomains(2)
	defer tx.Close()
	checkUnavailable := func() {
		t.Helper()
		v, ok, err := tx.GetAsOf(addr, domain, key, 1)
		if v != nil || ok || !errors.Is(err, ErrStateDomainHistoryUnavailable) {
			t.Fatalf("historical value = %x/%t/%v", v, ok, err)
		}
	}
	if v, ok, err := tx.GetAsOf(addr, domain, key, 1); err != nil || !ok || !bytes.Equal(v, []byte{1}) {
		t.Fatalf("legacy historical value = %x/%v/%v", v, ok, err)
	}
	requireStorageOK(t, rawdb.DeleteStateDomainChanges(f.disk, 2))
	checkUnavailable()
	requireStorageOK(t, rawdb.DeleteStateTxRange(f.disk, 2))
	checkUnavailable()
	f.state.SetDomainChangeSetWriterRange(NewArchiveJournalCaptureWriter(3), 3, common.Hash{3}, 3, 3)
	checkUnavailable()
}

func TestStrictStorageAndCodePropagateHydrationErrors(t *testing.T) {
	a, slot := testAddr(51), common.Hash{31: 1}
	s := newTestStateDB(t)
	requireStorageOK(t, rawdb.WriteStateAccountLatest(s.db.DiskDB(), a, []byte{0xff}))
	r := NewPersistentHistoryReader(s.db.DiskDB(), s, 5)
	if _, err := r.StorageAt(a, slot, 5); err == nil || len(r.cache) != 0 {
		t.Fatalf("storage cached failed load: %v", err)
	}
	if _, err := s.GetCodeStrict(a); err == nil {
		t.Fatal("strict code hid failure")
	}
	if _, _, err := s.GetCodeReadOnlyStrict(a); err == nil {
		t.Fatal("read-only code hid failure")
	}
	if _, _, err := s.ReadContractABIStrict(a); err == nil {
		t.Fatal("ABI hid failure")
	}
	if _, err := r.BalanceAt(a, 6); err == nil {
		t.Fatal("balance hid failure")
	}
	s = newTestStateDB(t)
	s.SetState(a, slot, common.Hash{31: 42})
	s.setError(errors.New("prior storage failure"))
	if _, err := s.GetStateStrict(a, slot); err == nil {
		t.Fatal("cache hit hid failure")
	}
}

func TestLiveBalanceDoesNotMaterializeAux(t *testing.T) {
	f := newHistoryFixture(t)
	a := testAddr(52)
	f.applyBlock(common.Hash{1}, func(s *StateDB) { s.AddBalance(a, 42) })
	requireStorageOK(t, rawdb.WriteStateKVLatest(f.disk, a, 0, kvdomains.AccountResourceAux, accountResourceKey, []byte{0xff}))
	s, err := New(common.Hash{}, f.state.db)
	requireStorageOK(t, err)
	r := NewPersistentHistoryReader(f.disk, s, 1)
	if got, err := r.BalanceAt(a, 2); err != nil || got != 42 {
		t.Fatalf("balance = %d/%v", got, err)
	}
	if _, err := r.AccountAt(a, 1); err == nil {
		t.Fatal("invalid resource row not detected by full read")
	}
}

func TestStrictMissingAndCorruptCodeNeverPopulateSize(t *testing.T) {
	a := testAddr(53)
	hash := common.Keccak256([]byte{1})
	for _, source := range []string{"missing", "hot", "cold", "admission"} {
		t.Run(source, func(t *testing.T) {
			s := stateDBWithCodeHash(newTestStateDB(t).db, a, hash)
			index := rawdb.NewCodeSizeIndex(8)
			rawdb.AttachCodeSizeIndex(s.db.DiskDB(), index)
			defer rawdb.DetachCodeSizeIndex(s.db.DiskDB())
			bad := []byte{2}
			switch source {
			case "missing":
				s.SetCodeColdHistory(&countingColdCodeHistory{}, 3)
				var missing *StateCodeMissingError
				_, err := s.GetCodeStrict(a)
				if !errors.As(err, &missing) || missing.Address != a || missing.Hash != hash {
					t.Fatalf("missing = %v", err)
				}
				r := NewPersistentHistoryReader(s.db.DiskDB(), s, 1)
				if _, err := r.AccountAt(a, 1); !errors.Is(err, ErrStateCodeMissing) {
					t.Fatalf("live history error = %v", err)
				}
				return
			case "cold":
				s.SetCodeColdHistory(&countingColdCodeHistory{code: bad}, 3)
			default:
				s.codeStore = rawDBStateCodeStore{reader: diagnosticCodeReader{bad}}
			}
			if source == "admission" && s.readStateCode(hash) != nil {
				t.Fatal("corrupt code escaped admission")
			}
			if size := s.GetCodeSize(a); size != 0 {
				t.Fatalf("size %d", size)
			}
			var corrupt *StateCodeCorruptError
			if !errors.As(s.Error(), &corrupt) || corrupt.Hash != hash || corrupt.Actual != common.Keccak256(bad) {
				t.Fatalf("corrupt error = %v", s.Error())
			}
			if _, ok := index.Lookup(hash); ok {
				t.Fatal("corrupt size admitted")
			}
		})
	}
}

func TestPresentEmptyContractMetadataIsCorrupt(t *testing.T) {
	f := newHistoryFixture(t)
	a, slot := testAddr(55), common.Hash{31: 4}
	f.applyBlock(common.Hash{1}, func(s *StateDB) { s.AddBalance(a, 17) })
	requireStorageOK(t, rawdb.WriteStateKVLatest(f.disk, a, 0, kvdomains.ContractMetadata, contractMetaKVKey, nil))
	r := NewPersistentHistoryReader(f.disk, nil, 1)
	if _, err := r.ContractAt(a, 1); err == nil {
		t.Fatal("empty contract accepted")
	}
	if _, err := r.StorageAt(a, slot, 1); err == nil {
		t.Fatal("storage assumed legacy layout")
	}
	if _, err := storageRowKeyFromFlatLatest(r.hotLatest(), a, 0, slot); err == nil {
		t.Fatal("flat layout assumed legacy")
	}
	for _, fast := range []bool{false, true} {
		if _, _, err := r.storageLayoutInfoAt(a, 0, 1, fast, "test"); err == nil {
			t.Fatalf("block layout fast=%t", fast)
		}
		if _, _, err := r.storageLayoutInfoAtTxNum(a, 0, 1, 1, fast, "test"); err == nil {
			t.Fatalf("tx layout fast=%t", fast)
		}
	}
}
