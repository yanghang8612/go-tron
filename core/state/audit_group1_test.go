package state

import (
	"bytes"
	"math/big"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// STATE-01: CopyBlockExecutionBase / Copy + SetTransactionVersionedValueReader
// must not return stale block-start values from prewarmed split-domain caches.
func TestTransactionVersionedReaderSplitDomainsBypassPrewarmedCaches(t *testing.T) {
	for _, cloneMode := range []string{"copy", "copy_block_execution_base"} {
		t.Run(cloneMode, func(t *testing.T) {
			source := newTestStateDB(t)
			addr := testAddr(0xa1)
			oldWitnessSigner := testAddr(0xa2)
			newWitnessSigner := testAddr(0xa3)
			oldVoteAddr := testAddr(0xa4)
			newVoteAddr := testAddr(0xa5)

			source.CreateAccount(addr, corepb.AccountType_Normal)
			source.SetTRC10BalanceByName(addr, []byte("TOK"), 100)
			source.SetTRC10Balance(addr, 1000001, 200)
			source.FreezeV1Bandwidth(addr, 300, 1000)
			source.FreezeV1Energy(addr, 400, 1000)
			source.FreezeV1TronPower(addr, 500, 1000)
			source.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 600)
			source.AddFreezeV2(addr, corepb.ResourceCode_ENERGY, 700)
			source.AddFrozenSupply(addr, []*corepb.Account_Frozen{{FrozenBalance: 800, ExpireTime: 2000}})
			source.SetVotes(addr, []*corepb.Vote{{VoteAddress: oldVoteAddr.Bytes(), VoteCount: 10}})
			source.SetPermissions(
				addr,
				&corepb.Permission{Type: corepb.Permission_Owner, Id: 0, PermissionName: "owner-old", Threshold: 1, Keys: []*corepb.Key{{Address: addr.Bytes(), Weight: 1}}},
				&corepb.Permission{Type: corepb.Permission_Witness, Id: 1, PermissionName: "witness-old", Threshold: 1, Keys: []*corepb.Key{{Address: oldWitnessSigner.Bytes(), Weight: 1}}},
				[]*corepb.Permission{{Type: corepb.Permission_Active, Id: 2, PermissionName: "active-old", Threshold: 1, Keys: []*corepb.Key{{Address: addr.Bytes(), Weight: 1}}}},
			)
			root, err := source.Commit()
			if err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			// Reopen clean block-start StateDB and prewarm every split-domain cache & point cache.
			prewarmed, err := New(root, source.db)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			if got := prewarmed.GetTRC10BalanceByName(addr, []byte("TOK")); got != 100 {
				t.Fatalf("prewarm asset=%d", got)
			}
			if got := prewarmed.GetTRC10Balance(addr, 1000001); got != 200 {
				t.Fatalf("prewarm assetV2=%d", got)
			}
			if got := prewarmed.WitnessPermissionAddress(addr); got != oldWitnessSigner {
				t.Fatalf("prewarm witness signer=%s", got.Hex())
			}
			if perm, err := prewarmed.AccountPermissionByID(addr, 2); err != nil || perm == nil || perm.PermissionName != "active-old" {
				t.Fatalf("prewarm active perm=%v err=%v", perm, err)
			}
			if bw, en, err := prewarmed.GetAccountFrozenResourceTotals(addr); err != nil || bw != 900 || en != 1100 {
				t.Fatalf("prewarm frozen totals bw=%d en=%d err=%v", bw, en, err)
			}
			// Full GetAccount populates all *Loaded flags too.
			if acc := prewarmed.GetAccount(addr); acc == nil {
				t.Fatal("prewarm GetAccount nil")
			}

			if cloneMode == "copy_block_execution_base" {
				// Simulate a reverted retry template so CopyBlockExecutionBase retains
				// the object along with all its prewarmed clean split-domain caches.
				snap := prewarmed.Snapshot()
				prewarmed.AddBalance(addr, 1)
				prewarmed.RevertToSnapshot(snap)
			}

			var worker *StateDB
			if cloneMode == "copy" {
				worker, err = prewarmed.Copy()
				if err != nil {
					t.Fatalf("Copy: %v", err)
				}
			} else {
				worker, err = prewarmed.CopyBlockExecutionBase()
				if err != nil {
					t.Fatalf("CopyBlockExecutionBase: %v", err)
				}
			}

			// Prepare versioned post-images for every split domain from predecessor tx 1.
			newResBytes, err := encodeAccountResource(&corepb.Account_AccountResource{
				FrozenBalanceForEnergy: &corepb.Account_Frozen{FrozenBalance: 4444, ExpireTime: 9000},
			})
			if err != nil {
				t.Fatal(err)
			}
			newOwnerPermBytes, err := encodeAccountPermission(&corepb.Permission{
				Type: corepb.Permission_Owner, Id: 0, PermissionName: "owner-new", Threshold: 2,
				Keys: []*corepb.Key{{Address: addr.Bytes(), Weight: 2}},
			})
			if err != nil {
				t.Fatal(err)
			}
			newWitnessPermBytes, err := encodeAccountPermission(&corepb.Permission{
				Type: corepb.Permission_Witness, Id: 1, PermissionName: "witness-new", Threshold: 1,
				Keys: []*corepb.Key{{Address: newWitnessSigner.Bytes(), Weight: 1}},
			})
			if err != nil {
				t.Fatal(err)
			}
			newActivePermBytes, err := encodeAccountPermission(&corepb.Permission{
				Type: corepb.Permission_Active, Id: 2, PermissionName: "active-new", Threshold: 3,
				Keys: []*corepb.Key{{Address: addr.Bytes(), Weight: 3}},
			})
			if err != nil {
				t.Fatal(err)
			}
			newVoteBytes, err := encodeAccountVote(&corepb.Vote{VoteAddress: newVoteAddr.Bytes(), VoteCount: 99})
			if err != nil {
				t.Fatal(err)
			}
			newFrozenBWBytes, err := encodeAccountFrozen(&corepb.Account_Frozen{FrozenBalance: 3333, ExpireTime: 9000})
			if err != nil {
				t.Fatal(err)
			}
			newTronPowerBytes, err := encodeAccountFrozen(&corepb.Account_Frozen{FrozenBalance: 5555, ExpireTime: 9000})
			if err != nil {
				t.Fatal(err)
			}
			newFrozenSupplyBytes, err := encodeAccountFrozen(&corepb.Account_Frozen{FrozenBalance: 8888, ExpireTime: 9500})
			if err != nil {
				t.Fatal(err)
			}

			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountAsset, LogicalKey: "TOK"}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: encodeAccountAuxInt64(1111)}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountAssetV2, LogicalKey: "1000001"}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: encodeAccountAuxInt64(2222)}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: string(accountResourceKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newResBytes}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountPermissionAux, LogicalKey: string(accountOwnerPermissionKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newOwnerPermBytes}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountPermissionAux, LogicalKey: string(accountWitnessPermissionKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newWitnessPermBytes}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountPermissionAux, LogicalKey: string(accountActivePermissionKey(2))}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newActivePermBytes}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountVotesAux, LogicalKey: string(accountVoteKey(0))}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newVoteBytes}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountFrozenV2Aux, LogicalKey: string(accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH))}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: encodeAccountFrozenV2Value(0, 6666)}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountFrozenV2Aux, LogicalKey: string(accountFrozenV2Key(corepb.ResourceCode_ENERGY))}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: encodeAccountFrozenV2Value(1, 7777)}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountFrozenBandwidthAux, LogicalKey: string(accountFrozenBandwidthKey(0))}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newFrozenBWBytes}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountTronPowerAux, LogicalKey: string(accountTronPowerKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newTronPowerBytes}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountFrozenSupplyAux, LogicalKey: string(accountFrozenSupplyKey(0))}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: newFrozenSupplyBytes}},
				},
			}
			worker.SetTransactionVersionedValueReader(reader, 2)

			// Verify every split domain sees the versioned post-image, NOT prewarmed values.
			if got := worker.GetTRC10BalanceByName(addr, []byte("TOK")); got != 1111 {
				t.Fatalf("versioned Asset=%d, want 1111", got)
			}
			if got := worker.GetTRC10Balance(addr, 1000001); got != 2222 {
				t.Fatalf("versioned AssetV2=%d, want 2222", got)
			}
			if got := worker.FrozenV1ResourceAmount(addr, corepb.ResourceCode_ENERGY); got != 4444 {
				t.Fatalf("versioned AccountResource energy=%d, want 4444", got)
			}
			if perm, err := worker.AccountPermissionByID(addr, 0); err != nil || perm == nil || perm.PermissionName != "owner-new" {
				t.Fatalf("versioned owner perm=%v err=%v", perm, err)
			}
			if perm, err := worker.AccountPermissionByID(addr, 2); err != nil || perm == nil || perm.PermissionName != "active-new" {
				t.Fatalf("versioned active perm=%v err=%v", perm, err)
			}
			if got := worker.WitnessPermissionAddress(addr); got != newWitnessSigner {
				t.Fatalf("versioned witnessPermissionSigner=%s, want %s", got.Hex(), newWitnessSigner.Hex())
			}
			votes := worker.GetVotes(addr)
			if len(votes) != 1 || !bytes.Equal(votes[0].VoteAddress, newVoteAddr.Bytes()) || votes[0].VoteCount != 99 {
				t.Fatalf("versioned votes=%+v", votes)
			}
			bw, en, err := worker.GetAccountFrozenResourceTotals(addr)
			if err != nil {
				t.Fatalf("GetAccountFrozenResourceTotals: %v", err)
			}
			if bw != 3333+6666 {
				t.Fatalf("versioned frozen bandwidth=%d, want %d", bw, 3333+6666)
			}
			if en != 4444+7777 {
				t.Fatalf("versioned frozen energy=%d, want %d", en, 4444+7777)
			}
			if got := worker.FrozenV1ResourceAmount(addr, corepb.ResourceCode_TRON_POWER); got != 5555 {
				t.Fatalf("versioned tron power=%d, want 5555", got)
			}
			// FrozenSupply & full GetAccount: must not short-circuit on stale loaded flags;
			// prefix-based split domains must emit an unsupported prefix read to OCC.
			var rec TransactionAccessRecorder
			rec.Reset(16)
			worker.SetTransactionAccessRecorder(&rec)
			acc := worker.GetAccount(addr)
			worker.SetTransactionAccessRecorder(nil)
			if acc == nil || acc.Proto().TronPower == nil || acc.Proto().TronPower.FrozenBalance != 5555 {
				t.Fatalf("GetAccount under versioned reader returned stale TronPower: %+v", acc)
			}
			if got := acc.Proto().GetAssetV2()["1000001"]; got != 2222 {
				t.Fatalf("GetAccount().Proto().AssetV2[\"1000001\"]=%d, want 2222", got)
			}
			if len(acc.Proto().GetFrozenSupply()) != 1 || acc.Proto().GetFrozenSupply()[0].GetFrozenBalance() != 8888 {
				t.Fatalf("GetAccount().Proto().FrozenSupply=%+v, want single balance 8888", acc.Proto().GetFrozenSupply())
			}
			if !rec.Unsupported() {
				t.Fatal("GetAccount prefix materialization under versioned reader did not record prefix read dependency")
			}
		})
	}
}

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

// STATE-04: TransactionAccessRecorder and VisitTransactionAccessWritesSince
// must accept TVMStorage (Proposal 99/102) and storage-preimage journal entries.
func TestTransactionAccessRecorderAllowsTVMStorageAndPreimageJournal(t *testing.T) {
	for _, protectLegacy := range []bool{false, true} {
		name := "proposal99"
		if protectLegacy {
			name = "proposal102"
		}
		t.Run(name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
			t.Cleanup(func() { _ = db.Close() })
			s, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			addr := testAddr(0xc1)
			slot1 := tcommon.Hash{31: 1}
			slot2 := tcommon.Hash{31: 2}
			val1 := tcommon.Hash{31: 0xaa}
			val2 := tcommon.Hash{31: 0xbb}

			s.CreateAccount(addr, corepb.AccountType_Contract)
			legacyKey := LegacyStorageRowKey(addr, slot1, nil)
			if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], val1[:]); err != nil {
				t.Fatal(err)
			}
			root, err := s.Commit()
			if err != nil {
				t.Fatal(err)
			}

			s, err = New(root, db)
			if err != nil {
				t.Fatal(err)
			}
			var rec TransactionAccessRecorder
			rec.Reset(32)
			s.SetTransactionAccessRecorder(&rec)
			mark := s.JournalMark()

			store := &TVMStorage{Optimize: true, ProtectLegacyReads: protectLegacy}
			got, exists, alias, err := store.Read(s, addr, slot1)
			if err != nil || !exists || alias || got != val1 {
				t.Fatalf("Read slot1: got=%x exists=%v alias=%v err=%v", got, exists, alias, err)
			}
			if err := store.Write(s, addr, slot1, val2); err != nil {
				t.Fatalf("Write slot1: %v", err)
			}
			s.RecordContractStoragePreimage(addr, legacyKey[:], slot1)
			recItem, ok := makeStoragePreimageRecord(addr, 0, LegacyStorageRowKey(addr, slot2, nil).Bytes(), slot2)
			if !ok {
				t.Fatal("makeStoragePreimageRecord failed")
			}
			s.RecordStoragePreimages([]StoragePreimageRecord{recItem})
			s.SetTransactionAccessRecorder(nil)

			if rec.WritesUnsupported() {
				t.Fatalf("TransactionAccessRecorder marked writes unsupported for %s + preimages", name)
			}
			if !s.VisitTransactionAccessWritesSince(mark, func(TransactionAccessKey) bool { return true }) {
				t.Fatalf("VisitTransactionAccessWritesSince returned false for %s + preimages", name)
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

// STATE-15: JavaAccountStateRoot must delete accounts marked by SelfDestruct or DeleteAccount.
func TestJavaAccountStateRootDeletesSelfDestructAndDeleteAccountJournal(t *testing.T) {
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
			if mode == "self_destruct" {
				s.SelfDestruct(gone)
			} else {
				s.DeleteAccount(gone)
			}
			root2, err := s.JavaAccountStateRoot(root1, mark1)
			if err != nil {
				t.Fatalf("JavaAccountStateRoot block 2: %v", err)
			}

			// Reference trie where gone never existed.
			ref := newTestStateDB(t)
			refMark := ref.JournalMark()
			ref.CreateAccount(keep, corepb.AccountType_Normal)
			ref.AddBalance(keep, 100)
			wantRoot, err := ref.JavaAccountStateRoot(tcommon.Hash{}, refMark)
			if err != nil {
				t.Fatalf("reference JavaAccountStateRoot: %v", err)
			}
			if root2 != wantRoot {
				t.Fatalf("%s root=%s, want %s (deleted account not removed from trie)", mode, root2.Hex(), wantRoot.Hex())
			}
		})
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
