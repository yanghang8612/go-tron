package state

import (
	"bytes"
	"fmt"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type stubColdChangeHistory struct {
	changes []*rawdb.StateDomainChange
}

func (s *stubColdChangeHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	for _, c := range s.changes {
		if c.TxNum < fromTxNum || c.TxNum > toTxNum {
			continue
		}
		cont, err := fn(c)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

// STATE-02: PersistentHistoryReader.AccountAt with coldHistory != nil must return
// complete split-domain state for (a) gen-0 accounts, (b) split-domain keys mutated
// or deleted in the hot window above the cold frontier, and (c) gen-1 recreated
// accounts queried at historical gen-0.
func TestHistoricalAccountAtWithColdHistorySplitDomains(t *testing.T) {
	f := newHistoryFixture(t)
	addrGen0 := testAddr(0x61)
	addrRecreate := testAddr(0x62)
	voteAddr := testAddr(0x63)

	// Block 1: seed all split domains for both gen-0 accounts.
	f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
		for _, addr := range []tcommon.Address{addrGen0, addrRecreate} {
			s.CreateAccount(addr, corepb.AccountType_Normal)
			s.AddBalance(addr, 1000)
			s.SetTRC10BalanceByName(addr, []byte("TOK"), 111)
			s.SetTRC10Balance(addr, 1000001, 222)
			s.FreezeV1Bandwidth(addr, 333, 5000)
			s.FreezeV1Energy(addr, 444, 5000)
			s.FreezeV1TronPower(addr, 555, 5000)
			s.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 666)
			s.AddFrozenSupply(addr, []*corepb.Account_Frozen{{FrozenBalance: 777, ExpireTime: 9000}})
			s.SetVotes(addr, []*corepb.Vote{{VoteAddress: voteAddr.Bytes(), VoteCount: 15}})
			s.SetPermissions(
				addr,
				&corepb.Permission{Type: corepb.Permission_Owner, Id: 0, PermissionName: "own1", Threshold: 1, Keys: []*corepb.Key{{Address: addr.Bytes(), Weight: 1}}},
				nil,
				[]*corepb.Permission{{Type: corepb.Permission_Active, Id: 2, PermissionName: "act1", Threshold: 1, Keys: []*corepb.Key{{Address: addr.Bytes(), Weight: 1}}}},
			)
		}
	})

	// Export block 1 into cold history snapshot (cold frontier = block 1),
	// leaving blocks 2 and 3 strictly in the hot window!
	r1, _, err := rawdb.ReadStateTxRange(f.disk, 1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(f.disk, dir, r1.BeginTxNum, r1.EndTxNum, "history/state-domain-change-b1.seg")
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshots.PublishManifest(dir, snapshots.NewManifest(r1.BeginTxNum, r1.EndTxNum, refs)); err != nil {
		t.Fatal(err)
	}

	// Block 2 (hot window): mutate and delete split-domain rows on addrGen0,
	// and delete addrRecreate.
	f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
		s.SetTRC10Balance(addrGen0, 1000001, 999)
		if err := s.DeleteAccountKV(addrGen0, kvdomains.AccountAsset, []byte("TOK")); err != nil {
			t.Fatal(err)
		}
		s.ClearVotes(addrGen0)
		s.DeleteAccount(addrRecreate)
	})

	// Block 3 (hot window): recreate addrRecreate at generation 1 with different state.
	f.applyBlock(tcommon.Hash{3}, func(s *StateDB) {
		s.CreateAccount(addrRecreate, corepb.AccountType_Normal)
		s.SetTRC10Balance(addrRecreate, 1000001, 8888)
	})
	// Block 4 (hot window): advance head past block 3 so both block 1 (gen-0)
	// and block 3 (gen-1) exercise historical AccountAt reconstruction.
	f.applyBlock(tcommon.Hash{4}, func(s *StateDB) {
		s.AddBalance(addrGen0, 1)
	})

	mgr, err := snapshots.OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}

	// Test both production snapshot Manager cold history AND generic non-prefixed coldHistory!
	coldBackends := []struct {
		name string
		cold StateDomainChangeColdHistory
	}{
		{"snapshot_manager", mgr},
		{"generic_cold_history", &stubColdChangeHistory{changes: collectStateDomainChanges(t, f.disk, 1)}},
	}

	for _, tc := range coldBackends {
		t.Run(tc.name, func(t *testing.T) {
			reader := NewPersistentHistoryReaderWithColdHistory(f.disk, nil, f.head, tc.cold)

			// (a) + (b): gen-0 account at block 1, with hot-window mutations/deletions in block 2.
			acc1, err := reader.AccountAt(addrGen0, 1)
			if err != nil || acc1 == nil {
				t.Fatalf("AccountAt(addrGen0, 1): acc=%v err=%v", acc1, err)
			}
			pb := acc1.Proto()
			if pb.Asset["TOK"] != 111 || pb.AssetV2["1000001"] != 222 {
				t.Fatalf("block 1 TRC10 assets=%v / %v, want TOK=111 1000001=222", pb.Asset, pb.AssetV2)
			}
			if pb.OwnerPermission == nil || pb.OwnerPermission.PermissionName != "own1" || len(pb.ActivePermission) != 1 {
				t.Fatalf("block 1 permissions=%v / %v", pb.OwnerPermission, pb.ActivePermission)
			}
			if len(pb.Votes) != 1 || pb.Votes[0].VoteCount != 15 {
				t.Fatalf("block 1 votes=%+v, want 1 vote count=15", pb.Votes)
			}
			if len(pb.Frozen) != 1 || pb.Frozen[0].FrozenBalance != 333 {
				t.Fatalf("block 1 frozen BW=%+v, want 333", pb.Frozen)
			}
			if pb.AccountResource == nil || pb.AccountResource.FrozenBalanceForEnergy == nil || pb.AccountResource.FrozenBalanceForEnergy.FrozenBalance != 444 {
				t.Fatalf("block 1 AccountResource=%+v, want energy=444", pb.AccountResource)
			}
			if pb.TronPower == nil || pb.TronPower.FrozenBalance != 555 {
				t.Fatalf("block 1 TronPower=%+v, want 555", pb.TronPower)
			}
			if len(pb.FrozenV2) != 1 || pb.FrozenV2[0].Amount != 666 {
				t.Fatalf("block 1 FrozenV2=%+v, want 666", pb.FrozenV2)
			}
			if len(pb.FrozenSupply) != 1 || pb.FrozenSupply[0].FrozenBalance != 777 {
				t.Fatalf("block 1 FrozenSupply=%+v, want 777", pb.FrozenSupply)
			}

			// (c): gen-1 recreated account queried at block 1 (gen-0) and block 3 (gen-1).
			rec1, err := reader.AccountAt(addrRecreate, 1)
			if err != nil || rec1 == nil {
				t.Fatalf("AccountAt(addrRecreate, 1): acc=%v err=%v", rec1, err)
			}
			if rec1.Proto().Asset["TOK"] != 111 || rec1.Proto().AssetV2["1000001"] != 222 {
				t.Fatalf("recreated gen-0 assets at block 1=%v / %v", rec1.Proto().Asset, rec1.Proto().AssetV2)
			}
			rec3, err := reader.AccountAt(addrRecreate, 3)
			if err != nil || rec3 == nil {
				t.Fatalf("AccountAt(addrRecreate, 3): acc=%v err=%v", rec3, err)
			}
			if rec3.Proto().AssetV2["1000001"] != 8888 || rec3.Proto().Asset["TOK"] != 0 {
				t.Fatalf("recreated gen-1 assets at block 3=%v / %v", rec3.Proto().Asset, rec3.Proto().AssetV2)
			}
		})
	}
}

// STATE-12: historicalLatestView.GetLatest must return stored KV rows for gen-0 accounts
// (where KVGeneration returns ok=false, gen=0) at both block boundary and useTxNum=true.
func TestHistoricalLatestViewGetLatestGen0Account(t *testing.T) {
	f := newHistoryFixture(t)
	owner := testAddr(0x64)
	domain := kvdomains.SystemReward
	key := []byte("gen0-key")

	f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
		s.CreateAccount(owner, corepb.AccountType_Normal)
		if err := s.SetAccountKV(owner, domain, key, []byte("val-b1")); err != nil {
			t.Fatal(err)
		}
	})
	f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
		if err := s.SetAccountKV(owner, domain, key, []byte("val-b2")); err != nil {
			t.Fatal(err)
		}
	})

	reader := f.reader()
	r1, ok, err := rawdb.ReadStateTxRange(f.disk, 1)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(1): ok=%v err=%v", ok, err)
	}

	viewBlock := historicalLatestView{reader: reader, blockNum: 1}
	got, exists, err := viewBlock.GetLatest(owner, domain, key)
	if err != nil || !exists || string(got) != "val-b1" {
		t.Fatalf("GetLatest(block=1) = (%q, %v, %v), want val-b1", got, exists, err)
	}

	viewTx := historicalLatestView{reader: reader, blockNum: 1, useTxNum: true, targetTxNum: r1.EndTxNum}
	got, exists, err = viewTx.GetLatest(owner, domain, key)
	if err != nil || !exists || string(got) != "val-b1" {
		t.Fatalf("GetLatest(useTxNum=true) = (%q, %v, %v), want val-b1", got, exists, err)
	}
}

// STATE-13: Upgrading a gen-0 EOA to a contract via CREATE2 (non-empty TrxHash/Version=1)
// must not cause pre-CREATE2 StorageAt / storageLayoutInfoAt to borrow head ContractMetadata.
func TestHistoricalStorageLayoutDoesNotBorrowFutureContractMetaForEOA(t *testing.T) {
	f := newHistoryFixture(t)
	addr := testAddr(0x65)
	slot := tcommon.Hash{31: 0x07}
	valAtCreate2 := tcommon.Hash{31: 0x99}

	// Block 1: addr is a generation-0 EOA (AccountType_Normal).
	f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 500)
	})

	// Block 2: addr is upgraded in-place via CREATE2 (same generation 0) with TrxHash & Version=1.
	trxHash := bytes.Repeat([]byte{0xab}, 32)
	f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
		s.SetAccountType(addr, corepb.AccountType_Contract)
		s.SetContract(addr, &contractpb.SmartContract{
			ContractAddress: addr.Bytes(),
			TrxHash:         trxHash,
			Version:         1,
		})
		s.SetState(addr, slot, valAtCreate2)
	})

	reader := f.reader()
	// Verify storageLayoutInfoAt(isContract=false) at block 1 does NOT borrow head's metadata.
	_, layoutExists, err := reader.storageLayoutInfoAt(addr, 0, 1, false, "eoa-block-1")
	if err != nil {
		t.Fatalf("storageLayoutInfoAt block 1: %v", err)
	}
	if layoutExists {
		t.Fatal("pre-CREATE2 EOA borrowed future head ContractMetadata at block 1")
	}
	r1, _, err := rawdb.ReadStateTxRange(f.disk, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, layoutExistsTx, err := reader.storageLayoutInfoAtTxNum(addr, 0, 1, r1.EndTxNum, false, "eoa-tx-1")
	if err != nil {
		t.Fatalf("storageLayoutInfoAtTxNum block 1: %v", err)
	}
	if layoutExistsTx {
		t.Fatal("pre-CREATE2 EOA borrowed future head ContractMetadata at txNum")
	}

	// Verify StorageAt at block 1 returns zero and at block 2 returns valAtCreate2.
	got1, err := reader.StorageAt(addr, slot, 1)
	if err != nil || got1 != (tcommon.Hash{}) {
		t.Fatalf("StorageAt(block 1) = (%x, %v), want zero", got1, err)
	}
	got2, err := reader.StorageAt(addr, slot, 2)
	if err != nil || got2 != valAtCreate2 {
		t.Fatalf("StorageAt(block 2) = (%x, %v), want %x", got2, err, valAtCreate2)
	}
}

// STATE-09: Differential test comparing collectEarliestStateKVPrevByPrefix against
// legacy collectStateDomainChangesByPrefix reverse-replay across hot-only, cold-only,
// overlapping hot+cold, same-tx multi-seq mutations, deletions, and present-empty values.
func TestHistoricalReadStateKVPrefixAsOfEarliestDifferential(t *testing.T) {
	owner := testAddr(0x66)
	domain := kvdomains.SystemReward
	prefix := []byte("p/")

	type scenario struct {
		name       string
		hotChanges []*rawdb.StateDomainChange
		coldChange []*rawdb.StateDomainChange
		latestRows map[string][]byte
		targetTx   uint64
		headTx     uint64
	}
	mkChange := func(block, tx, seq uint64, key string, prevExists bool, prev []byte, nextExists bool, next []byte) *rawdb.StateDomainChange {
		return &rawdb.StateDomainChange{
			BlockNum:   block,
			BlockHash:  tcommon.Hash{31: byte(block)},
			TxNum:      tx,
			Seq:        seq,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 0,
			Domain:     domain,
			Key:        []byte(key),
			PrevExists: prevExists,
			Prev:       prev,
			NextExists: nextExists,
			Next:       next,
		}
	}

	scenarios := []scenario{
		{
			name:     "hot_only_multi_version_and_same_tx_multi_seq",
			targetTx: 1,
			headTx:   10,
			latestRows: map[string][]byte{
				"p/a": []byte("a-final"),
				"p/b": []byte{}, // present-empty
				"p/d": []byte("d-untouched"),
			},
			hotChanges: []*rawdb.StateDomainChange{
				// p/a mutated multiple times across same tx (seq 2, 1) and later tx
				mkChange(2, 2, 2, "p/a", true, []byte("a-mid"), true, []byte("a-t2s2")),
				mkChange(2, 2, 1, "p/a", true, []byte("a-t1"), true, []byte("a-mid")),
				mkChange(3, 5, 1, "p/a", true, []byte("a-t2s2"), true, []byte("a-final")),
				// p/b became present-empty from absent
				mkChange(2, 3, 1, "p/b", false, nil, true, []byte("b-mid")),
				mkChange(4, 8, 1, "p/b", true, []byte("b-mid"), true, []byte{}),
				// p/c existed as present-empty at t1, then deleted
				mkChange(2, 4, 1, "p/c", true, []byte{}, false, nil),
			},
		},
		{
			name:     "cold_only",
			targetTx: 2,
			headTx:   8,
			latestRows: map[string][]byte{
				"p/k1": []byte("v3"),
			},
			coldChange: []*rawdb.StateDomainChange{
				mkChange(3, 5, 2, "p/k1", true, []byte("v2"), true, []byte("v3")),
				mkChange(3, 5, 1, "p/k1", true, []byte("v1"), true, []byte("v2")),
				mkChange(4, 7, 1, "p/k2", true, []byte("deleted-later"), false, nil),
			},
		},
		{
			name:     "overlapping_hot_and_cold",
			targetTx: 1,
			headTx:   10,
			latestRows: map[string][]byte{
				"p/x": []byte("x-end"),
				"p/y": []byte("y-end"),
			},
			hotChanges: []*rawdb.StateDomainChange{
				mkChange(3, 5, 1, "p/x", true, []byte("x-mid"), true, []byte("x-end")),
				mkChange(4, 8, 1, "p/y", true, []byte("y-mid"), true, []byte("y-end")),
			},
			coldChange: []*rawdb.StateDomainChange{
				// Duplicate of hot change at tx 5 + earlier change at tx 2
				mkChange(3, 5, 1, "p/x", true, []byte("x-mid"), true, []byte("x-end")),
				mkChange(2, 2, 1, "p/x", true, []byte("x-orig"), true, []byte("x-mid")),
				// y created at tx 3 (absent at targetTx=1)
				mkChange(2, 3, 1, "p/y", false, nil, true, []byte("y-mid")),
			},
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			for k, v := range sc.latestRows {
				if err := rawdb.WriteStateKVLatest(disk, owner, 0, domain, []byte(k), v); err != nil {
					t.Fatal(err)
				}
			}
			for _, c := range sc.hotChanges {
				if err := rawdb.WriteStateDomainChange(disk, c); err != nil {
					t.Fatal(err)
				}
			}
			var cold StateDomainChangeColdHistory
			if len(sc.coldChange) > 0 {
				cold = &stubColdChangeHistory{changes: sc.coldChange}
			}
			r := NewPersistentHistoryReaderWithColdHistory(disk, nil, 10, cold)

			// Reference: old reverse-replay via collectStateDomainChangesByPrefix
			want := make(map[string][]byte)
			if err := r.readStateKVLatestPrefixInto(owner, 0, domain, prefix, sc.headTx, want); err != nil {
				t.Fatal(err)
			}
			changes, err := r.collectStateDomainChangesByPrefix(sc.targetTx, sc.headTx, owner, 0, domain, prefix)
			if err != nil {
				t.Fatal(err)
			}
			for i := len(changes) - 1; i >= 0; i-- {
				ch := changes[i]
				if ch.PrevExists {
					want[string(ch.Key)] = append([]byte(nil), ch.Prev...)
				} else {
					delete(want, string(ch.Key))
				}
			}

			// New implementation: readStateKVPrefixAsOfTxNum (uses collectEarliestStateKVPrevByPrefix)
			got := make(map[string][]byte)
			if err := r.readStateKVPrefixAsOfTxNum(owner, 0, domain, prefix, sc.targetTx, sc.headTx, func(key, value []byte) (bool, error) {
				got[string(key)] = append([]byte(nil), value...)
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}

			if len(got) != len(want) {
				t.Fatalf("key count=%d want %d (got=%v want=%v)", len(got), len(want), got, want)
			}
			for k, wv := range want {
				gv, ok := got[k]
				if !ok || !bytes.Equal(gv, wv) {
					t.Fatalf("key %q: got (%x, ok=%v), want %x", k, gv, ok, wv)
				}
			}
		})
	}
}

// STATE-09 benchmark: 10,000 changes over 100 distinct keys.
func BenchmarkReadStateKVPrefixAsOfTxNum(b *testing.B) {
	disk := ethrawdb.NewMemoryDatabase()
	owner := testAddr(0x67)
	domain := kvdomains.SystemReward
	prefix := []byte("bench/")

	const numKeys = 100
	const totalChanges = 10_000
	changes := make([]*rawdb.StateDomainChange, 0, totalChanges)
	for k := 0; k < numKeys; k++ {
		key := fmt.Appendf(nil, "bench/%04d", k)
		if err := rawdb.WriteStateKVLatest(disk, owner, 0, domain, key, []byte("final-value-bytes-0123456789")); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < totalChanges; i++ {
		k := i % numKeys
		txNum := uint64(i + 2)
		key := fmt.Appendf(nil, "bench/%04d", k)
		changes = append(changes, &rawdb.StateDomainChange{
			BlockNum:   txNum,
			BlockHash:  tcommon.Hash{31: byte(txNum)},
			TxNum:      txNum,
			Seq:        1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 0,
			Domain:     domain,
			Key:        key,
			PrevExists: true,
			Prev:       fmt.Appendf(nil, "prev-val-%06d-padding-bytes", i),
			NextExists: true,
			Next:       fmt.Appendf(nil, "next-val-%06d-padding-bytes", i),
		})
	}
	r := NewPersistentHistoryReaderWithColdHistory(disk, nil, totalChanges+2, &stubColdChangeHistory{changes: changes})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		if err := r.readStateKVPrefixAsOfTxNum(owner, 0, domain, prefix, 1, totalChanges+2, func(_, _ []byte) (bool, error) {
			count++
			return true, nil
		}); err != nil {
			b.Fatal(err)
		}
		if count != numKeys {
			b.Fatalf("count=%d, want %d", count, numKeys)
		}
	}
}
