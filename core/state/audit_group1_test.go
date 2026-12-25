package state

import (
	"bytes"
	"math/big"
	"sync"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// STATE-03: SetAccountType revert must restore pb.Type and match accountProto
// both when temporal history is disabled (accountScalarChange) and enabled.
func TestSetAccountTypeJournalRevertRestoresTypeAndProto(t *testing.T) {
	for _, historyEnabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "history_disabled", true: "history_enabled"}[historyEnabled], func(t *testing.T) {
			s := newTestStateDB(t)
			addr := testAddr(0xb1)
			s.CreateAccount(addr, corepb.AccountType_Normal)
			if _, err := s.Commit(); err != nil {
				t.Fatal(err)
			}
			if historyEnabled {
				if _, err := s.BeginDomainChangeStage(s.db.DiskDB(), &rawdb.StateTxRange{
					BlockNum: 1, BlockHash: tcommon.Hash{1}, BeginTxNum: 1, EndTxNum: 1,
				}); err != nil {
					t.Fatal(err)
				}
			}

			if got, ok := s.GetAccountType(addr); !ok || got != corepb.AccountType_Normal {
				t.Fatalf("initial type=(%v, %v), want Normal", got, ok)
			}
			snap := s.Snapshot()
			s.SetAccountType(addr, corepb.AccountType_Contract)
			if got, ok := s.GetAccountType(addr); !ok || got != corepb.AccountType_Contract {
				t.Fatalf("updated type=(%v, %v), want Contract", got, ok)
			}
			s.RevertToSnapshot(snap)

			if got, ok := s.GetAccountType(addr); !ok || got != corepb.AccountType_Normal {
				t.Fatalf("reverted type=(%v, %v), want Normal", got, ok)
			}
			obj := s.stateObjects[addr]
			if obj == nil || obj.account == nil {
				t.Fatal("missing stateObject after revert")
			}
			encoded, err := obj.deterministicAccountProto()
			if err != nil {
				t.Fatalf("deterministicAccountProto: %v", err)
			}
			decoded, err := types.UnmarshalAccountStorageCoreV4(encoded, addr)
			if err != nil {
				t.Fatalf("UnmarshalAccountStorageCoreV4: %v", err)
			}
			if decoded.Type() != corepb.AccountType_Normal {
				t.Fatalf("decoded accountProto type=%v, want Normal", decoded.Type())
			}
		})
	}
}

// STATE-05: Overlay coherence between SetState (dirtyStorage/storage) and
// TVMStorage / WriteLegacyTVMStorageRow (kvDirty), plus GetStateStrict over durable 48B rows.
func TestStorageOverlayCoherenceAndGetStateStrict(t *testing.T) {
	t.Run("SetState_then_TVMStorageWrite_commit_and_revert", func(t *testing.T) {
		s := newTestStateDB(t)
		addr := testAddr(0xd1)
		slot := tcommon.Hash{31: 1}
		v1 := tcommon.Hash{31: 0x11}
		v2 := tcommon.Hash{31: 0x22}

		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slot, v1)

		snap := s.Snapshot()
		tvmStore := &TVMStorage{Optimize: true, ProtectLegacyReads: false}
		if err := tvmStore.Write(s, addr, slot, v2); err != nil {
			t.Fatalf("TVMStorage.Write: %v", err)
		}
		if got, err := s.GetStateStrict(addr, slot); err != nil || got != v2 {
			t.Fatalf("before revert GetStateStrict=%x err=%v, want %x", got, err, v2)
		}

		// Reverting must restore V1 in dirtyStorage/storage.
		s.RevertToSnapshot(snap)
		if got := s.GetState(addr, slot); got != v1 {
			t.Fatalf("after revert GetState=%x, want %x", got, v1)
		}
		if got, err := s.GetStateStrict(addr, slot); err != nil || got != v1 {
			t.Fatalf("after revert GetStateStrict=%x err=%v, want %x", got, err, v1)
		}

		// Re-apply TVMStorage.Write and commit: durable state must have V2 and no resurrected legacy V1.
		tvmStore2 := &TVMStorage{Optimize: true, ProtectLegacyReads: false}
		if err := tvmStore2.Write(s, addr, slot, v2); err != nil {
			t.Fatalf("TVMStorage.Write 2: %v", err)
		}
		root, err := s.Commit()
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != v2 {
			t.Fatalf("committed GetStateStrict=%x err=%v, want %x", got, err, v2)
		}
		legacyKey := LegacyStorageRowKey(addr, slot, nil)
		if raw, ok, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:]); err != nil || ok {
			t.Fatalf("legacy row resurrected after commit: raw=%x ok=%v err=%v", raw, ok, err)
		}
	})

	t.Run("SetState_then_WriteLegacyTVMStorageRow_update_and_delete", func(t *testing.T) {
		s := newTestStateDB(t)
		addr := testAddr(0xd2)
		slotUpdate := tcommon.Hash{31: 1}
		slotDelete := tcommon.Hash{31: 2}
		v1 := tcommon.Hash{31: 0x11}
		v2 := tcommon.Hash{31: 0x22}

		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slotUpdate, v1)
		s.SetState(addr, slotDelete, v1)

		rowUpdate := s.LegacyTVMStorageRowKey(addr, slotUpdate)
		rowDelete := s.LegacyTVMStorageRowKey(addr, slotDelete)

		snap := s.Snapshot()
		if err := s.WriteLegacyTVMStorageRow(addr, rowUpdate, v2, nil); err != nil {
			t.Fatal(err)
		}
		if err := s.WriteLegacyTVMStorageRow(addr, rowDelete, tcommon.Hash{}, nil); err != nil {
			t.Fatal(err)
		}
		s.RevertToSnapshot(snap)
		if got := s.GetState(addr, slotUpdate); got != v1 {
			t.Fatalf("reverted slotUpdate=%x, want %x", got, v1)
		}
		if got := s.GetState(addr, slotDelete); got != v1 {
			t.Fatalf("reverted slotDelete=%x, want %x", got, v1)
		}

		if err := s.WriteLegacyTVMStorageRow(addr, rowUpdate, v2, nil); err != nil {
			t.Fatal(err)
		}
		if err := s.WriteLegacyTVMStorageRow(addr, rowDelete, tcommon.Hash{}, nil); err != nil {
			t.Fatal(err)
		}
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if got := s2.GetState(addr, slotUpdate); got != v2 {
			t.Fatalf("committed slotUpdate=%x, want %x", got, v2)
		}
		if got, exists := s2.GetStateWithExist(addr, slotDelete); exists || got != (tcommon.Hash{}) {
			t.Fatalf("committed slotDelete=(%x, %v), want deleted", got, exists)
		}
	})

	t.Run("WriteLegacyTVMStorageRow_then_SetState_coherence", func(t *testing.T) {
		s := newTestStateDB(t)
		addr := testAddr(0xd3)
		slot := tcommon.Hash{31: 3}
		v1 := tcommon.Hash{31: 0x33}
		v2 := tcommon.Hash{31: 0x44}

		s.CreateAccount(addr, corepb.AccountType_Contract)
		row := s.LegacyTVMStorageRowKey(addr, slot)
		if err := s.WriteLegacyTVMStorageRow(addr, row, v1, nil); err != nil {
			t.Fatal(err)
		}
		snap := s.Snapshot()
		s.SetState(addr, slot, v2)
		if got := s.GetState(addr, slot); got != v2 {
			t.Fatalf("SetState after WriteLegacyTVMStorageRow GetState=%x, want %x", got, v2)
		}
		s.RevertToSnapshot(snap)
		if got := s.GetState(addr, slot); got != v1 {
			t.Fatalf("reverted SetState GetState=%x, want %x", got, v1)
		}
		s.SetState(addr, slot, v2)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if got := s2.GetState(addr, slot); got != v2 {
			t.Fatalf("committed GetState=%x, want %x", got, v2)
		}
	})

	t.Run("GetStateStrict_after_SetState_over_durable_48B_row", func(t *testing.T) {
		s := newTestStateDB(t)
		addr := testAddr(0xd4)
		slot := tcommon.Hash{31: 4}
		vOpt := tcommon.Hash{31: 0xaa}
		vNew := tcommon.Hash{31: 0xbb}

		s.CreateAccount(addr, corepb.AccountType_Contract)
		tvmStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if err := tvmStore.Write(s, addr, slot, vOpt); err != nil {
			t.Fatal(err)
		}
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vOpt {
			t.Fatalf("initial durable 48B GetStateStrict=%x err=%v, want %x", got, err, vOpt)
		}
		s2.SetState(addr, slot, vNew)
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vNew {
			t.Fatalf("GetStateStrict after SetState over durable 48B=%x err=%v, want %x", got, err, vNew)
		}
	})
}

// STATE-14: SetContract(addr, nil) followed by a reverted SetContract(addr, newMeta)
// must preserve contractMetaDirty=true, not resurrect disk metadata, clear contractRuntimeLoaded,
// and delete durable metadata on Commit.
func TestContractMetaNilThenRevertedWritePreservesDeleteAndClearsRuntime(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(0xe1)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, &contractpb.SmartContract{
		ContractAddress:            addr.Bytes(),
		Name:                       "durable-meta",
		ConsumeUserResourcePercent: 50,
	})
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	// Warm ContractRuntime before delete.
	if rt, ok := s2.ContractRuntime(addr); !ok || rt.ConsumeUserResourcePercent != 50 {
		t.Fatalf("initial ContractRuntime=(%+v, %v)", rt, ok)
	}

	// Tx 1: delete contract metadata.
	s2.SetContract(addr, nil)

	// Tx 2: snapshot -> write new metadata -> revert.
	snap := s2.Snapshot()
	s2.SetContract(addr, &contractpb.SmartContract{
		ContractAddress:            addr.Bytes(),
		Name:                       "reverted-meta",
		ConsumeUserResourcePercent: 75,
	})
	s2.RevertToSnapshot(snap)

	obj := s2.stateObjects[addr]
	if obj == nil || !obj.contractMetaDirty {
		t.Fatalf("expected contractMetaDirty=true after reverting write over nil delete")
	}
	if obj.contractRuntimeLoaded || obj.contractRuntimeExists {
		t.Fatalf("stale contractRuntime flags remained set: loaded=%v exists=%v", obj.contractRuntimeLoaded, obj.contractRuntimeExists)
	}
	if raw, ok, err := s2.GetContractMetadataBytes(addr); err != nil || ok || raw != nil {
		t.Fatalf("GetContractMetadataBytes resurrected metadata: raw=%x ok=%v err=%v", raw, ok, err)
	}
	if got := s2.GetContract(addr); got != nil {
		t.Fatalf("GetContract resurrected metadata: %+v", got)
	}
	if rt, ok := s2.ContractRuntime(addr); ok {
		t.Fatalf("ContractRuntime resurrected metadata: %+v", rt)
	}

	root2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s3, err := New(root2, s2.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := s3.GetContract(addr); got != nil {
		t.Fatalf("durable metadata survived Commit: %+v", got)
	}
}

// JavaAccountStateRoot parity with java-tron AccountStore.delete():
// java-tron's AccountStateCallBack.deleteAccount() has zero callers; AccountStore.delete()
// never deletes from accountTrie, so a self-destructed contract retains the AccountStateEntity
// written by its final AccountStore.put() (balance=0, allowance=0 after transfer-out).
func TestJavaAccountStateRootRetainsSelfDestructLeafLikeJavaTron(t *testing.T) {
	for _, mode := range []string{"self_destruct", "delete_account"} {
		t.Run(mode, func(t *testing.T) {
			s := newTestStateDB(t)
			keep := testAddr(0xf1)
			gone := testAddr(0xf2)

			mark0 := s.JournalMark()
			s.CreateAccount(keep, corepb.AccountType_Normal)
			s.AddBalance(keep, 100)
			s.CreateAccount(gone, corepb.AccountType_Contract)
			s.AddBalance(gone, 50)
			root1, err := s.JavaAccountStateRoot(tcommon.Hash{}, mark0)
			if err != nil {
				t.Fatalf("JavaAccountStateRoot block 1: %v", err)
			}
			if _, err := s.Commit(); err != nil {
				t.Fatal(err)
			}

			mark1 := s.JournalMark()
			// Drain balance like Program.suicide() before deletion.
			if err := s.SubBalance(gone, 50); err != nil {
				t.Fatal(err)
			}
			s.AddBalance(keep, 50)
			if mode == "self_destruct" {
				s.SelfDestruct(gone)
				s.FinalizeTransaction()
			} else {
				s.DeleteAccount(gone)
			}
			root2, err := s.JavaAccountStateRoot(root1, mark1)
			if err != nil {
				t.Fatalf("JavaAccountStateRoot block 2: %v", err)
			}

			// Reference trie where gone retains its final balance=0, allowance=0 leaf
			// (matching java-tron AccountStore.put + AccountStore.delete without trie.delete).
			ref := newTestStateDB(t)
			refMark := ref.JournalMark()
			ref.CreateAccount(keep, corepb.AccountType_Normal)
			ref.AddBalance(keep, 150)
			ref.CreateAccount(gone, corepb.AccountType_Contract)
			wantRoot, err := ref.JavaAccountStateRoot(tcommon.Hash{}, refMark)
			if err != nil {
				t.Fatalf("reference JavaAccountStateRoot: %v", err)
			}
			if root2 != wantRoot {
				t.Fatalf("%s root=%s, want %s (java-tron retains final AccountStateEntity leaf on delete)", mode, root2.Hex(), wantRoot.Hex())
			}
		})
	}
}

// TestJavaAccountStateRootUnconditionalPutTouch verifies that MarkJavaAccountStorePut
// (and TransferAllTRC10Balance on an empty asset map) refreshes accountTrie leaves
// identically to java-tron's unconditional AccountStore.put, and discards the touch
// when its enclosing snapshot reverts.
func TestJavaAccountStateRootUnconditionalPutTouch(t *testing.T) {
	s := newTestStateDB(t)
	contract := testAddr(0xc1)
	sr := testAddr(0xc2)

	// Create contract and SR without putting SR's later allowance into accountTrie.
	mark0 := s.JournalMark()
	s.CreateAccount(contract, corepb.AccountType_Contract)
	s.CreateAccount(sr, corepb.AccountType_Normal)
	root1, err := s.JavaAccountStateRoot(tcommon.Hash{}, mark0)
	if err != nil {
		t.Fatalf("JavaAccountStateRoot block 1: %v", err)
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}

	// Simulate out-of-tx block reward updating SR allowance outside JournalMark.
	s.AddAllowance(sr, 16_000_000)

	// Reverted touch must NOT leak into JavaAccountStateRoot.
	markRev := s.JournalMark()
	snap := s.Snapshot()
	s.TransferAllTRC10Balance(contract, sr) // empty TRC10 map
	s.RevertToSnapshot(snap)
	rootRev, err := s.JavaAccountStateRoot(root1, markRev)
	if err != nil {
		t.Fatalf("JavaAccountStateRoot reverted: %v", err)
	}
	if rootRev != root1 {
		t.Fatalf("reverted TransferAllTRC10Balance changed accountStateRoot: got %s want %s", rootRev.Hex(), root1.Hex())
	}

	// Committed empty TransferAllTRC10Balance MUST refresh both contract and SR leaves
	// (picking up SR's updated allowance, matching MUtil.java:39-40).
	markCommit := s.JournalMark()
	s.TransferAllTRC10Balance(contract, sr)
	rootCommit, err := s.JavaAccountStateRoot(root1, markCommit)
	if err != nil {
		t.Fatalf("JavaAccountStateRoot committed: %v", err)
	}
	if rootCommit == root1 {
		t.Fatalf("empty TransferAllTRC10Balance failed to refresh SR leaf in accountStateRoot")
	}

	// Verify exact match against reference trie containing SR's allowance=16_000_000.
	ref := newTestStateDB(t)
	refMark := ref.JournalMark()
	ref.CreateAccount(contract, corepb.AccountType_Contract)
	ref.CreateAccount(sr, corepb.AccountType_Normal)
	ref.AddAllowance(sr, 16_000_000)
	wantRoot, err := ref.JavaAccountStateRoot(tcommon.Hash{}, refMark)
	if err != nil {
		t.Fatalf("reference JavaAccountStateRoot: %v", err)
	}
	if rootCommit != wantRoot {
		t.Fatalf("accountStateRoot=%s, want %s", rootCommit.Hex(), wantRoot.Hex())
	}
}

// STATE-17: Concurrent -race test racing OldRewardVISum/SettledWitnessVI against InvalidateCycle.
func TestOldRewardVICacheInvalidateCycleConcurrentRace(t *testing.T) {
	s := newTestStateDB(t)
	witness := testAddr(0xaa)
	s.CreateAccount(tcommon.SystemAccountAddress, corepb.AccountType_Normal)
	for cycle := int64(0); cycle < 8; cycle++ {
		s.WriteCycleReward(cycle, witness[:], 1000*(cycle+1))
		s.WriteCycleVote(cycle, witness[:], 10)
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	cache := NewOldRewardVICache()
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			reader, err := New(root, s.db)
			if err != nil {
				t.Errorf("reader %d New: %v", id, err)
				return
			}
			reader.SetOldRewardVICache(cache)
			for i := 0; i < 200; i++ {
				if sum, ok := reader.OldRewardVISum(witness, 0, 8, 20); ok && sum.Sign() <= 0 {
					t.Errorf("unexpected non-positive OldRewardVISum: %v", sum)
				}
				_, _ = reader.SettledWitnessVI(witness, int64(i%8), 20)
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 400; i++ {
			cache.InvalidateCycle(int64(i % 16))
		}
	}()
	wg.Wait()

	// Deterministic barrier test: pause an in-flight cache-miss load AFTER it
	// reads generation/inFlight, mutate backing reward in DB + call
	// InvalidateCycle(cycle > maxLoadedCycle), release the paused reader, and
	// assert the stale read is NOT committed to the cache (next lookup observes
	// the new mutated value!).
	cache2 := NewOldRewardVICache()
	seedReader, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	seedReader.SetOldRewardVICache(cache2)
	// Warm cycle 0 so maxLoadedCycle == 0 (cycle 5 will satisfy cycle > maxLoadedCycle).
	if sum0, ok := seedReader.OldRewardVISum(witness, 0, 1, 20); !ok || sum0.Sign() <= 0 {
		t.Fatalf("warm cycle 0 failed: sum=%v ok=%v", sum0, ok)
	}

	enteredLoad := make(chan struct{})
	releaseLoad := make(chan struct{})
	var barrierOnce sync.Once
	blockingReader := &barrierKVLatestReader{
		base: newRawdbAccountKVPhysicalLatestStore(s.db.DiskDB(), nil),
		onRead: func(domain kvdomains.KVDomain) {
			if domain == kvdomains.SystemReward {
				barrierOnce.Do(func() {
					close(enteredLoad)
					<-releaseLoad
				})
			}
		},
	}
	stalledS, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	stalledS.SetOldRewardVICache(cache2)
	stalledS.setAccountKVLatestView(blockingReader, nil)

	staleDone := make(chan struct{})
	go func() {
		defer close(staleDone)
		_, _ = stalledS.OldRewardVISum(witness, 5, 6, 20)
	}()

	<-enteredLoad
	// While stalledS is in flight reading old cycle-5 reward (6000/10), mutate
	// cycle 5 reward to 99000/10 in canonical DB and invalidate cycle 5!
	mutS, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	mutS.WriteCycleReward(5, witness[:], 99000)
	newRoot, err := mutS.Commit()
	if err != nil {
		t.Fatal(err)
	}
	cache2.InvalidateCycle(5)
	close(releaseLoad)
	<-staleDone

	// A fresh reader using cache2 MUST observe the new 99000/10 delta, NOT the
	// stale 6000/10 delta that completed after InvalidateCycle(5).
	verifyS, err := New(newRoot, s.db)
	if err != nil {
		t.Fatal(err)
	}
	verifyS.SetOldRewardVICache(cache2)
	gotSum, ok := verifyS.OldRewardVISum(witness, 5, 6, 20)
	if !ok {
		t.Fatal("verifyS.OldRewardVISum returned ok=false")
	}
	wantSum := new(big.Int).Mul(big.NewInt(99000), oldRewardDecimalOfVI)
	wantSum.Quo(wantSum, big.NewInt(10))
	if gotSum.Cmp(wantSum) != 0 {
		t.Fatalf("stale in-flight read poisoned OldRewardVICache: got %v, want %v", gotSum, wantSum)
	}
}

type barrierKVLatestReader struct {
	base   accountKVPhysicalLatestStore
	onRead func(domain kvdomains.KVDomain)
}

func (r *barrierKVLatestReader) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	// Read the pre-invalidation bytes BEFORE blocking so the resumed caller
	// genuinely attempts to publish the stale 6000/10 snapshot after
	// InvalidateCycle(5) has already advanced the cache generation.
	val, ok, err := r.base.ReadKVLatest(owner, 0, domain, key)
	if r.onRead != nil {
		r.onRead(domain)
	}
	return val, ok, err
}

// STATE-18: recordKVLatestEncodedValue followed by recordKVLatestValue must not
// mutate the caller's borrowed backing slice in place.
func TestDomainCommitmentBorrowedEncodedKVNotMutatedMuHash(t *testing.T) {
	owner := testAddr(0xbb)
	key := []byte("borrowed-key")
	arena := make([]byte, 0, 64)
	arena = append(arena, rawdb.EncodeStateKVLatestValue([]byte("original-value"))...)
	origSnapshot := bytes.Clone(arena)

	commitment := NewDomainCommitmentStateWithGenerationResolver(&StateDB{}, func(tcommon.Address) (uint64, error) {
		return 0, nil
	})
	if err := commitment.recordPhysicalBefore(rawdb.StateKVLatestCommitmentKey(owner, 0, kvdomains.SystemReward, key), nil, false); err != nil {
		t.Fatal(err)
	}
	commitment.recordKVLatestEncodedValue(owner, 0, kvdomains.SystemReward, key, arena)
	commitment.recordKVLatestValue(owner, 0, kvdomains.SystemReward, key, []byte("overwritten-val"), true, false)

	if !bytes.Equal(arena, origSnapshot) {
		t.Fatalf("borrowed encodedValue backing slice was mutated in place: got %x, want %x", arena, origSnapshot)
	}
	updates, err := commitment.latestUpdatesFromTouches()
	if err != nil {
		t.Fatal(err)
	}
	wantEncoded := rawdb.EncodeStateKVLatestValue([]byte("overwritten-val"))
	if len(updates) != 1 || !bytes.Equal(updates[0].Value, wantEncoded) {
		t.Fatalf("commitment update value=%x, want %x", updates[0].Value, wantEncoded)
	}
}
